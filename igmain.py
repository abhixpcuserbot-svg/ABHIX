import base64
import io
import json
import os
import tempfile
import threading
import time
import uuid
from typing import Dict, List, Optional, Tuple

from flask import Flask, jsonify, make_response, render_template_string, request
from flask_socketio import SocketIO, join_room
from instagrapi import Client
from instagrapi.exceptions import (
    ChallengeRequired,
    FeedbackRequired,
    LoginRequired,
    PleaseWaitFewMinutes,
)
from PIL import Image
import requests

CONSOLE_COOKIE_NAME = "pt_console_id"
OWNER_COOKIE_NAME = "pt_owner_token"
DEFAULT_STATE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pt_data")
STATE_FILE_PATH = os.environ.get("PT_STATE_FILE", os.path.join(DEFAULT_STATE_DIR, "pt_consoles_state.json"))

DEFAULT_SPAM_TEMPLATE = (
    "{target} > Kɪ Bʜᴇɴ Kᴏ Nᴀɴɢɪ Kʀᴋᴇ { Aʙʜɪ✘Pʀᴀᴛɪᴋ } Cʜᴏᴅᴇ >^° 😎 "
    "-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------\n"
    "----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------"
    "{target} > Kɪ Mᴀᴀ Cʜᴏᴅɴᴇ { ƛƁƲƧƖƔЄ } Kᴇ Bʜɢᴡᴀɴ Aᴀʏᴇ Hᴀɪ >^° 😎"
)

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("PANEL_SECRET_KEY", "haunted_red_secret_key")
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")


def render_message_text(raw_text: str, target: str) -> str:
    clean_target = (target or "TARGET").strip() or "TARGET"
    base_text = raw_text if (raw_text and raw_text.strip()) else DEFAULT_SPAM_TEMPLATE
    return base_text.replace("{target}", clean_target)


def decode_normalized_jpeg(data_url: str, max_side: int = 1080) -> Optional[str]:
    if not data_url:
        return None
    b64_data = data_url.split(",", 1)[1] if "," in data_url else data_url
    b64_data = b64_data.strip()
    if not b64_data:
        return None
    raw_bytes = base64.b64decode(b64_data)
    if not raw_bytes:
        return None

    with Image.open(io.BytesIO(raw_bytes)) as img:
        rgb_img = img.convert("RGB")
        if max(rgb_img.size) > max_side:
            rgb_img.thumbnail((max_side, max_side))
        ABHI, path = tempfile.mkstemp(suffix=".jpg")
        os.close(ABHI)
        rgb_img.save(path, format="JPEG", quality=90)
        return path


class UserPrivateConsole:
    def __init__(self, console_id: str, owner_token: str, created_at: Optional[float] = None, on_change=None):
        self.console_id = console_id
        self.owner_token = owner_token
        self.created_at = float(created_at) if created_at is not None else time.time()
        self._on_change = on_change
        self.room = f"console_{console_id}"
        self.active_nodes: Dict[str, Dict] = {}
        self.clients: Dict[str, Client] = {}
        self._pending_idp: Dict[str, Tuple[Client, str, str]] = {}
        self._stop_events: Dict[str, threading.Event] = {}
        self._lock = threading.Lock()

    def _default_node_record(self, node_name: str) -> Dict:
        return {
            "node": node_name,
            "status": "STOP",
            "engine": "STANDBY",
            "sent_count": 0,
            "failed_count": 0,
            "nc_done": 0,
            "nc_fail": 0,
            "gcs_count": "0 / 0",
            "active_gcs": "Standby • Ready for task",
            "delay_label": "15s",
            "status_note": "Ready in standby",
            "uptime_start": None,
            "last_config": {},
        }

    def _notify_change(self):
        if callable(self._on_change):
            try:
                self._on_change()
            except Exception:
                pass

    def export_record(self) -> Dict:
        with self._lock:
            nodes_snapshot = {}
            for node_name, data in self.active_nodes.items():
                nodes_snapshot[node_name] = {
                    "status": "STOP" if data.get("status") == "LIVE" else data.get("status", "STOP"),
                    "engine": data.get("engine", "STANDBY"),
                    "sent_count": int(data.get("sent_count", 0)),
                    "failed_count": int(data.get("failed_count", 0)),
                    "nc_done": int(data.get("nc_done", 0)),
                    "nc_fail": int(data.get("nc_fail", 0)),
                    "gcs_count": data.get("gcs_count", "0 / 0"),
                    "active_gcs": data.get("active_gcs", "Standby • Ready for task"),
                    "delay_label": data.get("delay_label", "15s"),
                    "status_note": "Restored • Ready to start",
                    "uptime_start": None,
                    "last_config": data.get("last_config") or {},
                }
            return {
                "console_id": self.console_id,
                "owner_token": self.owner_token,
                "created_at": self.created_at,
                "active_nodes": nodes_snapshot,
            }

    def restore_nodes(self, nodes_snapshot: Dict):
        with self._lock:
            self.active_nodes = {}
            for node_name, data in (nodes_snapshot or {}).items():
                if isinstance(data, dict):
                    rec = self._default_node_record(node_name)
                    rec.update(
                        {
                            "status": "STOP",
                            "engine": data.get("engine", "STANDBY"),
                            "sent_count": int(data.get("sent_count", 0)),
                            "failed_count": int(data.get("failed_count", 0)),
                            "nc_done": int(data.get("nc_done", 0)),
                            "nc_fail": int(data.get("nc_fail", 0)),
                            "gcs_count": data.get("gcs_count", "0 / 0"),
                            "active_gcs": data.get("active_gcs", "Standby • Ready for task"),
                            "delay_label": data.get("delay_label", "15s"),
                            "status_note": data.get("status_note", "Restored • Ready to start"),
                            "uptime_start": None,
                            "last_config": data.get("last_config") or {},
                        }
                    )
                    self.active_nodes[node_name] = rec

    def _update_node_fields(self, node: str, persist: bool = False, **fields):
        with self._lock:
            if node in self.active_nodes:
                self.active_nodes[node].update(fields)
        self.sync_nodes(persist=persist)

    def _increment_node_counter(self, node: str, key: str, delta: int = 1, persist: bool = False, **extra):
        with self._lock:
            if node in self.active_nodes:
                self.active_nodes[node][key] = int(self.active_nodes[node].get(key, 0)) + delta
                if extra:
                    self.active_nodes[node].update(extra)
        self.update_metrics()
        if persist:
            self._notify_change()

    def log_terminal(self, channel: str, node: str, message: str, level: str = "info"):
        socketio.emit(
            "terminal_log",
            {
                "channel": channel or "general",
                "timestamp": time.strftime("%H:%M:%S"),
                "node": node,
                "message": message,
                "level": level,
            },
            room=self.room,
        )

    def get_metrics(self) -> Dict:
        with self._lock:
            active_count = sum(1 for data in self.active_nodes.values() if data["status"] == "LIVE")
            total_sent = sum(int(data.get("sent_count", 0)) for data in self.active_nodes.values())
            return {
                "logged_count": len(self.active_nodes),
                "running_count": active_count,
                "total_sent": total_sent,
                "panel_uptime_sec": max(0, int(time.time() - self.created_at)),
            }

    def update_metrics(self):
        socketio.emit("metrics_update", self.get_metrics(), room=self.room)

    def get_matrix_status(self) -> List[Dict]:
        now = time.time()
        with self._lock:
            result = []
            for node, data in self.active_nodes.items():
                started = data.get("uptime_start")
                elapsed = int(now - started) if (data["status"] == "LIVE" and started) else 0
                result.append(
                    {
                        "node": node,
                        "engine": data.get("engine", "STANDBY"),
                        "status": data.get("status", "STOP"),
                        "uptime": (
                            f"{elapsed // 3600}h {(elapsed % 3600) // 60}m {elapsed % 60}s"
                            if data["status"] == "LIVE"
                            else "--"
                        ),
                        "timer_hms": (
                            f"{elapsed // 3600:02d}:{(elapsed % 3600) // 60:02d}:{elapsed % 60:02d}"
                            if data["status"] == "LIVE"
                            else "00:00:00"
                        ),
                        "total_dispatched": int(data.get("sent_count", 0)),
                        "failed_count": int(data.get("failed_count", 0)),
                        "nc_done": int(data.get("nc_done", 0)),
                        "nc_fail": int(data.get("nc_fail", 0)),
                        "gcs_count": data.get("gcs_count", "0 / 0"),
                        "active_gcs": data.get("active_gcs", "Standby • Ready for task"),
                        "delay_label": data.get("delay_label", "15s"),
                        "status_note": data.get("status_note", "Ready in standby"),
                        "last_config": data.get("last_config") or {},
                    }
                )
            return result

    def sync_nodes(self, persist: bool = False):
        self.update_metrics()
        socketio.emit("refresh_nodes_list", self.get_matrix_status(), room=self.room)
        if persist:
            self._notify_change()

    def _register_node_if_missing(self, clean_id: str, client: Client):
        with self._lock:
            self.clients[clean_id] = client
            if clean_id not in self.active_nodes:
                self.active_nodes[clean_id] = self._default_node_record(clean_id)
            else:
                self.active_nodes[clean_id]["status_note"] = "Authenticated • Ready"

    def authenticate_node(
        self,
        node_id: Optional[str],
        login_mode: str,
        session_id: Optional[str] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        otp_code: Optional[str] = None,
    ) -> str:
        clean_id = (username or node_id or "").strip().lstrip("@")
        if not clean_id:
            self.log_terminal("auth", "AUTH", "Username or account label is required.", "error")
            return "ERROR"

        try:
            if login_mode == "session":
                clean_sess = (session_id or "").strip()
                if not clean_sess:
                    self.log_terminal("auth", clean_id, "Session ID cookie string is empty.", "error")
                    return "ERROR"
                cl = Client()
                cl.login_by_sessionid(clean_sess)
                actual_user = getattr(cl, "username", None) or clean_id
                self._register_node_if_missing(actual_user, cl)
                self.log_terminal("auth", actual_user, "Logged in via real Instagram sessionid.", "success")
                self.sync_nodes(persist=True)
                return "SUCCESS"

            if login_mode == "idp":
                if not otp_code:
                    if not password:
                        self.log_terminal("auth", clean_id, "Password is required for login.", "error")
                        return "ERROR"
                    cl = Client()
                    try:
                        cl.login(clean_id, password)
                        actual_user = getattr(cl, "username", None) or clean_id
                        self._register_node_if_missing(actual_user, cl)
                        self.log_terminal("auth", actual_user, "Logged in directly with credentials.", "success")
                        self.sync_nodes(persist=True)
                        return "SUCCESS"
                    except ChallengeRequired:
                        with self._lock:
                            self._pending_idp[clean_id] = (cl, clean_id, password)
                        self.log_terminal(
                            "auth",
                            clean_id,
                            "Instagram challenge/2FA triggered. Enter verification code and click Step 2.",
                            "warning",
                        )
                        return "OTP_REQUIRED"
                else:
                    with self._lock:
                        pending = self._pending_idp.get(clean_id)
                    cl = pending[0] if pending else Client()
                    cl.challenge_code_handler = lambda _u, _c: otp_code.strip()
                    cl.login(clean_id, password or (pending[2] if pending else ""))
                    with self._lock:
                        self._pending_idp.pop(clean_id, None)
                    actual_user = getattr(cl, "username", None) or clean_id
                    self._register_node_if_missing(actual_user, cl)
                    self.log_terminal("auth", actual_user, "Verified challenge/2FA code and logged in.", "success")
                    self.sync_nodes(persist=True)
                    return "SUCCESS"

        except Exception as exc:
            self.log_terminal("auth", clean_id, f"Auth failed: {exc}", "error")
            return "ERROR"

        self.log_terminal("auth", clean_id, f"Unsupported login mode: {login_mode}", "error")
        return "ERROR"

    def _get_client(self, node: str) -> Optional[Client]:
        with self._lock:
            return self.clients.get(node)

    def _get_group_thread_ids(self, cl: Client, amount: int = 30) -> List[int]:
        threads = cl.direct_threads(amount=amount)
        gc_ids = [int(th.id) for th in threads if getattr(th, "is_group", False)]
        if gc_ids:
            return gc_ids
        return [int(th.id) for th in threads if getattr(th, "id", None) is not None]

    def _resolve_thread_ids(self, cl: Client, scope: str, thread_id: Optional[str]) -> List[int]:
        if scope == "single" and thread_id and str(thread_id).strip():
            digits = "".join(ch for ch in str(thread_id).strip() if ch.isdigit())
            return [int(digits)] if digits else []
        return self._get_group_thread_ids(cl, amount=30)

    def start_insta_api_spammer(
        self,
        selected_nodes: List[str],
        target_name: str,
        message_text: str,
        scope: str = "multi",
        thread_id: Optional[str] = None,
        delay: float = 15.0,
    ):
        rendered_block = render_message_text(message_text, target_name)
        preview_snippet = " ".join(rendered_block.split())[:72]
        cfg = {
            "engine": "insta_api",
            "scope": scope,
            "thread_id": thread_id or "",
            "target_name": target_name or "",
            "message_text": message_text or "",
            "delay": delay,
        }
        for node in selected_nodes:
            self._start_node_task(
                "insta_api",
                node,
                "Insta API",
                self._worker_insta_api,
                node,
                rendered_block,
                scope,
                thread_id,
                delay,
                delay_label=f"{delay:g}s",
                active_gcs=preview_snippet or f"Scope: {scope}",
                status_note="Dispatching message block",
                last_config=cfg,
            )

    def _worker_insta_api(
        self,
        node: str,
        rendered_message: str,
        scope: str,
        thread_id: Optional[str],
        delay: float,
        stop_evt: threading.Event,
    ):
        cl = self._get_client(node)
        if not cl:
            self.log_terminal("insta_api", node, "No authenticated Instagram client found for node.", "error")
            self._update_node_fields(node, persist=True, status_note="Re-login required (no session)")
            self.halt_node(node, "insta_api")
            return

        gc_cursor = 0
        while not stop_evt.is_set():
            try:
                if scope == "multi":
                    gc_list = self._get_group_thread_ids(cl, amount=30)
                    if not gc_list:
                        self.log_terminal("insta_api", node, "Multi mode: no GCs found on account.", "warning")
                        self._update_node_fields(node, gcs_count="0 / 0", status_note="No GCs found")
                    else:
                        idx = (gc_cursor % len(gc_list)) + 1
                        tid = gc_list[gc_cursor % len(gc_list)]
                        gc_cursor += 1
                        cl.direct_send(rendered_message, thread_ids=[tid])
                        self.log_terminal(
                            "insta_api",
                            node,
                            f"[MULTI] Sent full block to GC {tid} ({idx}/{len(gc_list)})",
                            "info",
                        )
                        self._increment_node_counter(
                            node,
                            "sent_count",
                            1,
                            persist=True,
                            gcs_count=f"{idx} / {len(gc_list)}",
                            active_gcs=f"GC {tid} • {' '.join(rendered_message.split())[:60]}",
                            status_note=f"Loop active ({idx}/{len(gc_list)}) ✓",
                        )
                else:
                    tids = self._resolve_thread_ids(cl, "single", thread_id)
                    if tids:
                        cl.direct_send(rendered_message, thread_ids=tids)
                        self.log_terminal("insta_api", node, f"Sent full block via instagrapi -> Threads:{tids}", "info")
                        self._increment_node_counter(
                            node,
                            "sent_count",
                            1,
                            persist=True,
                            gcs_count=f"1 / {len(tids)}",
                            active_gcs=f"Thread {tids[0]} • {' '.join(rendered_message.split())[:60]}",
                            status_note="Single thread loop ✓",
                        )
                    else:
                        self.log_terminal("insta_api", node, "Provide a valid numeric Single Thread ID.", "warning")
                        self._increment_node_counter(node, "failed_count", 1, status_note="Invalid thread ID")
            except (PleaseWaitFewMinutes, FeedbackRequired, ChallengeRequired, LoginRequired) as exc:
                self.log_terminal("insta_api", node, f"Instagram restriction/auth error: {exc}", "error")
                self._increment_node_counter(node, "failed_count", 1, persist=True, status_note="Rate-limit / auth stop")
                self.halt_node(node, "insta_api")
                return
            except Exception as exc:
                self.log_terminal("insta_api", node, f"Send error: {exc}", "error")
                self._increment_node_counter(node, "failed_count", 1, status_note=f"Error: {str(exc)[:42]}")

            if stop_evt.wait(max(0.5, delay)):
                break

    def start_photo_spammer(
        self,
        selected_nodes: List[str],
        filename: str,
        file_data_url: Optional[str],
        thread_id: Optional[str],
        delay: float = 15.0,
        scope: str = "multi",
    ):
        img_path = decode_normalized_jpeg(file_data_url or "")
        cfg = {
            "engine": "photo",
            "scope": scope,
            "thread_id": thread_id or "",
            "delay": delay,
        }
        for node in selected_nodes:
            self._start_node_task(
                "photo",
                node,
                "Photo Spammer",
                self._worker_photo_spammer,
                node,
                filename,
                img_path,
                thread_id,
                delay,
                scope,
                delay_label=f"{delay:g}s",
                active_gcs=f"Photo: {filename}",
                status_note="Sending photo stream",
                last_config=cfg,
            )

    def _worker_photo_spammer(
        self,
        node: str,
        filename: str,
        img_path: Optional[str],
        thread_id: Optional[str],
        delay: float,
        scope: str,
        stop_evt: threading.Event,
    ):
        cl = self._get_client(node)
        if not cl or not img_path or not os.path.exists(img_path):
            self.log_terminal("photo", node, f"Missing client or valid image file ({filename}).", "error")
            self._increment_node_counter(node, "failed_count", 1, status_note="Missing client or image")
            self.halt_node(node, "photo")
            return

        gc_cursor = 0
        try:
            while not stop_evt.is_set():
                try:
                    if scope == "multi":
                        gc_list = self._get_group_thread_ids(cl, amount=30)
                        if not gc_list:
                            self.log_terminal("photo", node, "Multi mode: no GCs found for photo send.", "warning")
                        else:
                            idx = (gc_cursor % len(gc_list)) + 1
                            tid = gc_list[gc_cursor % len(gc_list)]
                            gc_cursor += 1
                            cl.direct_send_photo(img_path, thread_ids=[tid])
                            self.log_terminal(
                                "photo",
                                node,
                                f"[MULTI] Sent photo ({filename}) to GC {tid} ({idx}/{len(gc_list)})",
                                "success",
                            )
                            self._increment_node_counter(
                                node,
                                "sent_count",
                                1,
                                persist=True,
                                gcs_count=f"{idx} / {len(gc_list)}",
                                active_gcs=f"GC {tid} • {filename}",
                                status_note=f"Photo loop ({idx}/{len(gc_list)}) ✓",
                            )
                    else:
                        tids = [int(thread_id.strip())] if (thread_id and thread_id.strip()) else [
                            int(th.id) for th in cl.direct_threads(amount=5)
                        ]
                        if not tids:
                            self.log_terminal("photo", node, "No direct threads available for photo send.", "warning")
                        else:
                            cl.direct_send_photo(img_path, thread_ids=tids)
                            self.log_terminal("photo", node, f"Sent real photo ({filename}) to {tids}", "success")
                            self._increment_node_counter(
                                node,
                                "sent_count",
                                1,
                                persist=True,
                                gcs_count=f"1 / {len(tids)}",
                                active_gcs=f"Thread {tids[0]} • {filename}",
                                status_note="Photo sent ✓",
                            )
                except Exception as exc:
                    self.log_terminal("photo", node, f"Photo send error: {exc}", "error")
                    self._increment_node_counter(node, "failed_count", 1, status_note=f"Error: {str(exc)[:42]}")

                if stop_evt.wait(max(0.5, delay)):
                    break
        finally:
            if img_path and os.path.exists(img_path):
                try:
                    os.remove(img_path)
                except OSError:
                    pass

    def _apply_group_photo(self, cl: Client, tid: int, img_path: str):
        if hasattr(cl, "direct_thread_update_photo"):
            return cl.direct_thread_update_photo(tid, img_path)

        url = f"https://i.instagram.com/api/v1/direct_v2/threads/{tid}/update_group_image/"
        headers = {
            "User-Agent": getattr(cl, "user_agent", None)
            or "Instagram 269.0.0.18.75 Android (26/8.0; 480dpi; 1080x1920; OnePlus; ONEPLUS A3010; OnePlus3; qcom; en_US; 441628882)",
            "X-IG-App-ID": "936619743392459",
        }
        with open(img_path, "rb") as f:
            resp = requests.post(
                url,
                data={"thread_id": str(tid)},
                files={"change_photo": (os.path.basename(img_path), f, "image/jpeg")},
                headers=headers,
                cookies=cl.cookie_jar,
                timeout=30,
            )
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        return resp.json() if resp.text else {}

    def start_gcpfp_changer(
        self,
        selected_nodes: List[str],
        filename: Optional[str],
        file_data_url: Optional[str],
        thread_id: Optional[str],
        delay: float = 15.0,
        scope: str = "multi",
    ):
        img_path = decode_normalized_jpeg(file_data_url or "")
        cfg = {
            "engine": "gcpfp",
            "scope": scope,
            "thread_id": thread_id or "",
            "delay": delay,
        }
        for node in selected_nodes:
            self._start_node_task(
                "gcpfp",
                node,
                "GCPFP",
                self._worker_gcpfp_changer,
                node,
                filename,
                img_path,
                thread_id,
                delay,
                scope,
                delay_label=f"{delay:g}s",
                active_gcs=f"GCPFP: {filename or 'image'}",
                status_note="Cycling group photos",
                last_config=cfg,
            )

    def _worker_gcpfp_changer(
        self,
        node: str,
        filename: Optional[str],
        img_path: Optional[str],
        thread_id: Optional[str],
        delay: float,
        scope: str,
        stop_evt: threading.Event,
    ):
        cl = self._get_client(node)
        if not cl:
            self.log_terminal("gcpfp", node, "No authenticated client found.", "error")
            self.halt_node(node, "gcpfp")
            return

        if not img_path or not os.path.exists(img_path):
            self.log_terminal("gcpfp", node, "Select a valid JPEG/JPG/PNG image for GCPFP.", "warning")
            self.halt_node(node, "gcpfp")
            return

        tid_digits = "".join(ch for ch in (thread_id or "").strip() if ch.isdigit())
        if scope != "multi" and not tid_digits:
            self.log_terminal(
                "gcpfp",
                node,
                "Provide a valid numeric Group Thread ID or switch routing mode to Multi GC.",
                "warning",
            )
            self.halt_node(node, "gcpfp")
            return

        gc_cursor = 0
        try:
            while not stop_evt.is_set():
                try:
                    if scope == "multi":
                        gc_list = self._get_group_thread_ids(cl, amount=30)
                        if not gc_list:
                            self.log_terminal("gcpfp", node, "Multi mode: no GCs found for GCPFP.", "warning")
                        else:
                            idx = (gc_cursor % len(gc_list)) + 1
                            tid = gc_list[gc_cursor % len(gc_list)]
                            gc_cursor += 1
                            self._apply_group_photo(cl, tid, img_path)
                            self.log_terminal(
                                "gcpfp",
                                node,
                                f"[MULTI] Updated photo on GC {tid} ({idx}/{len(gc_list)}) using {filename}",
                                "success",
                            )
                            self._increment_node_counter(
                                node,
                                "sent_count",
                                1,
                                persist=True,
                                gcs_count=f"{idx} / {len(gc_list)}",
                                active_gcs=f"GC {tid} • {filename or 'PFP'}",
                                status_note=f"GCPFP loop ({idx}/{len(gc_list)}) ✓",
                            )
                    else:
                        tid = int(tid_digits)
                        self._apply_group_photo(cl, tid, img_path)
                        self.log_terminal("gcpfp", node, f"Updated group photo on {tid} using {filename}", "success")
                        self._increment_node_counter(
                            node,
                            "sent_count",
                            1,
                            persist=True,
                            gcs_count="1 / 1",
                            active_gcs=f"GC {tid} • {filename or 'PFP'}",
                            status_note="GCPFP updated ✓",
                        )
                except Exception as exc:
                    self.log_terminal("gcpfp", node, f"GCPFP error: {exc}", "error")
                    self._increment_node_counter(node, "failed_count", 1, status_note=f"Error: {str(exc)[:42]}")

                if stop_evt.wait(max(0.5, delay)):
                    break
        finally:
            if img_path and os.path.exists(img_path):
                try:
                    os.remove(img_path)
                except OSError:
                    pass

    def _apply_group_title(self, cl: Client, tid: int, clean_title: str):
        if hasattr(cl, "direct_thread_update_title"):
            cl.direct_thread_update_title(tid, clean_title)
        elif hasattr(cl, "direct_thread_rename"):
            cl.direct_thread_rename(tid, clean_title)
        else:
            cl.private_request(
                f"direct_v2/threads/{tid}/update_title/",
                data={"title": clean_title, "thread_id": str(tid)},
            )

    def start_gcnc_lock(
        self,
        selected_nodes: List[str],
        thread_id: str,
        new_title: str,
        delay: float = 15.0,
        scope: str = "multi",
    ):
        cfg = {
            "engine": "gcnc",
            "scope": scope,
            "thread_id": thread_id or "",
            "new_title": new_title or "",
            "delay": delay,
        }
        for node in selected_nodes:
            self._start_node_task(
                "gcnc",
                node,
                "GCNC Lock",
                self._worker_gcnc_lock,
                node,
                thread_id,
                new_title,
                delay,
                scope,
                delay_label=f"{delay:g}s",
                active_gcs=f"NC: {(new_title or '').strip()[:55]}",
                status_note="Locking group title",
                last_config=cfg,
            )

    def _worker_gcnc_lock(
        self,
        node: str,
        thread_id: str,
        new_title: str,
        delay: float,
        scope: str,
        stop_evt: threading.Event,
    ):
        cl = self._get_client(node)
        if not cl:
            self.log_terminal("gcnc", node, "No authenticated client found.", "error")
            self.halt_node(node, "gcnc")
            return

        clean_title = (new_title or "").strip()
        if not clean_title:
            self.log_terminal("gcnc", node, "Provide a new title for GCNC.", "warning")
            self.halt_node(node, "gcnc")
            return

        tid_digits = "".join(ch for ch in (thread_id or "").strip() if ch.isdigit())
        if scope != "multi" and not tid_digits:
            self.log_terminal(
                "gcnc",
                node,
                "Provide a numeric Group Thread ID or switch routing mode to Multi GC.",
                "warning",
            )
            self.halt_node(node, "gcnc")
            return

        gc_cursor = 0
        while not stop_evt.is_set():
            try:
                if scope == "multi":
                    gc_list = self._get_group_thread_ids(cl, amount=30)
                    if not gc_list:
                        self.log_terminal("gcnc", node, "Multi mode: no GCs found for GCNC.", "warning")
                    else:
                        idx = (gc_cursor % len(gc_list)) + 1
                        tid = gc_list[gc_cursor % len(gc_list)]
                        gc_cursor += 1
                        self._apply_group_title(cl, tid, clean_title)
                        self.log_terminal(
                            "gcnc",
                            node,
                            f"[MULTI] Updated GC {tid} ({idx}/{len(gc_list)}) title to '{clean_title}'",
                            "success",
                        )
                        self._increment_node_counter(
                            node,
                            "nc_done",
                            1,
                            persist=True,
                            gcs_count=f"{idx} / {len(gc_list)}",
                            active_gcs=f"GC {tid} • {clean_title[:55]}",
                            status_note=f"NC locked ({idx}/{len(gc_list)}) ✓",
                        )
                else:
                    tid = int(tid_digits)
                    self._apply_group_title(cl, tid, clean_title)
                    self.log_terminal("gcnc", node, f"Updated thread {tid} title to '{clean_title}'", "success")
                    self._increment_node_counter(
                        node,
                        "nc_done",
                        1,
                        persist=True,
                        gcs_count="1 / 1",
                        active_gcs=f"GC {tid} • {clean_title[:55]}",
                        status_note="NC title locked ✓",
                    )
            except Exception as exc:
                self.log_terminal("gcnc", node, f"GCNC error: {exc}", "error")
                self._increment_node_counter(node, "nc_fail", 1, status_note=f"NC error: {str(exc)[:38]}")

            if stop_evt.wait(max(0.5, delay)):
                break

    def start_gc_creator(self, selected_nodes: List[str], prefix: str, usernames: List[str], delay: float = 3.0):
        clean_users = [u.strip().lstrip("@") for u in usernames if u.strip()]
        cfg = {
            "engine": "gc_creator",
            "prefix": prefix or "GC",
            "usernames": ", ".join(clean_users),
            "delay": delay,
        }
        for node in selected_nodes:
            self._start_node_task(
                "gc_creator",
                node,
                "GC Creator",
                self._worker_gc_creator,
                node,
                prefix,
                clean_users,
                delay,
                delay_label=f"{delay:g}s",
                active_gcs=f"Prefix: {(prefix or 'GC').strip()} • {', '.join(clean_users)[:45]}",
                status_note="Creating group threads",
                last_config=cfg,
            )

    def _worker_gc_creator(self, node: str, prefix: str, usernames: List[str], delay: float, stop_evt: threading.Event):
        cl = self._get_client(node)
        if not cl:
            self.log_terminal("gc_creator", node, "No authenticated client found.", "error")
            self.halt_node(node, "gc_creator")
            return

        if not usernames:
            self.log_terminal("gc_creator", node, "Provide at least one comma-separated username for GC Creator.", "warning")
            self.halt_node(node, "gc_creator")
            return

        count = 1
        while not stop_evt.is_set():
            try:
                user_ids = [int(cl.user_id_from_username(u)) for u in usernames]
                gc_name = f"{(prefix or 'GC').strip()} #{count}"
                created_thread = cl.direct_thread_create(user_ids, title=gc_name)
                created_tid = getattr(created_thread, "id", created_thread)
                self.log_terminal("gc_creator", node, f"Created real GC '{gc_name}' (thread={created_tid})", "success")
                self._increment_node_counter(
                    node,
                    "sent_count",
                    1,
                    persist=True,
                    active_gcs=f"Created {gc_name} ({created_tid})",
                    status_note=f"Created #{count} ✓",
                )
                count += 1
            except Exception as exc:
                err_text = str(exc)
                self._increment_node_counter(node, "failed_count", 1, status_note=f"Creator err: {err_text[:36]}")
                if "1545037" in err_text or "403" in err_text:
                    self.log_terminal(
                        "gc_creator",
                        node,
                        "Instagram blocked group creation (403 / 1545037) on this account/IP. Try another account or session.",
                        "error",
                    )
                    self.halt_node(node, "gc_creator")
                    return
                self.log_terminal("gc_creator", node, f"GC Creator error: {exc}", "error")

            if stop_evt.wait(max(1.5, delay)):
                break

    def _start_node_task(
        self,
        channel: str,
        node: str,
        engine_name: str,
        worker_func,
        *args,
        delay_label: str = "15s",
        active_gcs: str = "Active loop",
        status_note: str = "Running live",
        last_config: Optional[Dict] = None,
    ):
        self.halt_node(node, channel)
        stop_evt = threading.Event()
        with self._lock:
            self._stop_events[node] = stop_evt
            if node not in self.active_nodes:
                self.active_nodes[node] = self._default_node_record(node)
            self.active_nodes[node]["status"] = "LIVE"
            self.active_nodes[node]["engine"] = engine_name
            self.active_nodes[node]["uptime_start"] = time.time()
            self.active_nodes[node]["delay_label"] = delay_label
            self.active_nodes[node]["active_gcs"] = active_gcs
            self.active_nodes[node]["status_note"] = status_note
            if last_config is not None:
                self.active_nodes[node]["last_config"] = last_config
        threading.Thread(target=worker_func, args=(*args, stop_evt), daemon=True).start()
        self.log_terminal(channel, node, f"Started real engine [{engine_name}]", "success")
        self.sync_nodes(persist=True)

    def halt_node(self, node: str, channel: str = "general"):
        with self._lock:
            if node in self._stop_events:
                self._stop_events[node].set()
            was_live = False
            if node in self.active_nodes:
                was_live = self.active_nodes[node].get("status") == "LIVE"
                self.active_nodes[node]["status"] = "STOP"
                self.active_nodes[node]["engine"] = "STANDBY"
                self.active_nodes[node]["uptime_start"] = None
                self.active_nodes[node]["status_note"] = "Stopped • Standby"
        if was_live:
            self.log_terminal(channel, node, "Halted engine process.", "error")
        self.sync_nodes(persist=True)

    def remove_node(self, node: str):
        self.halt_node(node, "nodes")
        with self._lock:
            removed = False
            if node in self.active_nodes:
                del self.active_nodes[node]
                removed = True
            self.clients.pop(node, None)
        if removed:
            self.log_terminal("nodes", "SYSTEM", f"Removed node @{node}.", "error")
        self.sync_nodes(persist=True)


class ConsoleManager:
    def __init__(self, state_file: str = STATE_FILE_PATH):
        self._state_file = state_file
        self._consoles: Dict[str, UserPrivateConsole] = {}
        self._order: List[str] = []
        self._lock = threading.Lock()
        self._load_state()

    def _save_state_locked(self):
        try:
            payload = {
                "order": list(self._order),
                "consoles": {
                    cid: self._consoles[cid].export_record()
                    for cid in self._order
                    if cid in self._consoles
                },
            }
            parent_dir = os.path.dirname(self._state_file)
            if parent_dir:
                os.makedirs(parent_dir, exist_ok=True)
            ABHI, tmp_path = tempfile.mkstemp(dir=parent_dir or None, suffix=".json")
            try:
                with os.ABHIopen(ABHI, "w", encoding="utf-8") as f:
                    json.dump(payload, f, ensure_ascii=False, indent=2)
                os.replace(tmp_path, self._state_file)
            finally:
                if os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass
        except Exception:
            pass

    def persist_state(self):
        with self._lock:
            self._save_state_locked()

    def _load_state(self):
        if not self._state_file or not os.path.exists(self._state_file):
            return
        try:
            with open(self._state_file, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if not isinstance(raw, dict):
                return
            saved_consoles = raw.get("consoles") or {}
            saved_order = raw.get("order") or list(saved_consoles.keys())
            with self._lock:
                for cid in saved_order:
                    rec = saved_consoles.get(cid)
                    if not isinstance(rec, dict) or not rec.get("owner_token"):
                        continue
                    c = UserPrivateConsole(
                        console_id=cid,
                        owner_token=str(rec["owner_token"]),
                        created_at=rec.get("created_at"),
                        on_change=self.persist_state,
                    )
                    c.restore_nodes(rec.get("active_nodes") or {})
                    self._consoles[cid] = c
                    if cid not in self._order:
                        self._order.append(cid)
        except Exception:
            pass

    @staticmethod
    def _sanitize_id(raw_id: Optional[str]) -> Optional[str]:
        clean = (raw_id or "").strip()
        if not clean or len(clean) > 64:
            return None
        if not clean.replace("-", "").replace("_", "").isalnum():
            return None
        return clean

    def get_or_create_for_owner(self, owner_token: str, preferred_console_id: Optional[str] = None) -> Tuple[str, UserPrivateConsole]:
        clean_pref = self._sanitize_id(preferred_console_id)
        with self._lock:
            owned_ids = [cid for cid in self._order if cid in self._consoles and self._consoles[cid].owner_token == owner_token]
            if clean_pref and clean_pref in self._consoles and self._consoles[clean_pref].owner_token == owner_token:
                return clean_pref, self._consoles[clean_pref]
            if owned_ids:
                chosen_id = owned_ids[-1]
                return chosen_id, self._consoles[chosen_id]
            new_id = clean_pref or f"PT_{uuid.uuid4().hex[:8].upper()}"
            console_obj = UserPrivateConsole(new_id, owner_token=owner_token, on_change=self.persist_state)
            self._consoles[new_id] = console_obj
            if new_id not in self._order:
                self._order.append(new_id)
            self._save_state_locked()
            return new_id, console_obj

    def create_new_console_for_owner(self, owner_token: str) -> Tuple[str, UserPrivateConsole]:
        with self._lock:
            new_id = f"PT_{uuid.uuid4().hex[:8].upper()}"
            console_obj = UserPrivateConsole(new_id, owner_token=owner_token, on_change=self.persist_state)
            self._consoles[new_id] = console_obj
            self._order.append(new_id)
            self._save_state_locked()
            return new_id, console_obj

    def delete_console_for_owner(self, owner_token: str, target_console_id: str, active_console_id: str) -> Tuple[bool, str]:
        clean_target = (target_console_id or "").strip()
        with self._lock:
            console_obj = self._consoles.get(clean_target)
            if not console_obj or console_obj.owner_token != owner_token:
                return False, active_console_id
            for node_name in list(console_obj.active_nodes.keys()):
                console_obj.halt_node(node_name, "nodes")
            self._consoles.pop(clean_target, None)
            self._order = [cid for cid in self._order if cid != clean_target]
            remaining_owned = [
                cid for cid in self._order if cid in self._consoles and self._consoles[cid].owner_token == owner_token
            ]
            if remaining_owned:
                next_active = remaining_owned[-1]
            else:
                next_active = f"PT_{uuid.uuid4().hex[:8].upper()}"
                self._consoles[next_active] = UserPrivateConsole(
                    next_active, owner_token=owner_token, on_change=self.persist_state
                )
                self._order.append(next_active)
            self._save_state_locked()
            return True, next_active

    def list_consoles_for_owner(self, owner_token: str, active_id: Optional[str] = None) -> List[Dict]:
        with self._lock:
            items = []
            for cid in self._order:
                c = self._consoles.get(cid)
                if not c or c.owner_token != owner_token:
                    continue
                metrics = c.get_metrics()
                items.append(
                    {
                        "console_id": cid,
                        "active": cid == active_id,
                        "logged_count": metrics["logged_count"],
                        "running_count": metrics["running_count"],
                        "total_sent": metrics["total_sent"],
                        "panel_uptime_sec": metrics["panel_uptime_sec"],
                    }
                )
            return items


console_manager = ConsoleManager()


def get_or_issue_owner_token() -> str:
    raw_token = (request.cookies.get(OWNER_COOKIE_NAME) or "").strip()
    if raw_token and len(raw_token) <= 64 and raw_token.replace("-", "").isalnum():
        return raw_token
    return uuid.uuid4().hex


def get_request_console() -> Tuple[str, str, UserPrivateConsole]:
    owner_token = get_or_issue_owner_token()
    existing_console_id = request.cookies.get(CONSOLE_COOKIE_NAME)
    console_id, user_console = console_manager.get_or_create_for_owner(owner_token, existing_console_id)
    return owner_token, console_id, user_console


def attach_session_cookies(response, owner_token: str, console_id: str):
    is_secure = request.is_secure or request.headers.get("X-Forwarded-Proto", "").lower() == "https"
    max_age = 60 * 60 * 24 * 60
    response.set_cookie(
        OWNER_COOKIE_NAME,
        owner_token,
        max_age=max_age,
        httponly=False,
        secure=is_secure,
        samesite="Lax",
        path="/",
    )
    response.set_cookie(
        CONSOLE_COOKIE_NAME,
        console_id,
        max_age=max_age,
        httponly=False,
        secure=is_secure,
        samesite="Lax",
        path="/",
    )
    return response


COMBINED_HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <link rel="icon" href="data:,">
    <title>AP // 𝘼𝘽𝙐𝙎𝙄𝙑𝙀 // __CONSOLE_ID__</title>
    <style>
        :root {
            --bg-canvas: #f5f5f5;
            --rail-bg: #ffffff;
            --card-bg: #ffffff;
            --ink: #0c0c0c;
            --muted: #666666;
            --border-ink: #111111;
            --shadow-hard: 4px 4px 0px #0c0c0c;
            --shadow-sm: 2px 2px 0px #0c0c0c;
            --green-ok: #16a34a;
            --red-bad: #dc2626;
            --purple-val: #7c3aed;
            --amber-val: #d97706;
            --live-dot: #ff5a1f;
        }
        * { box-sizing: border-box; }
        body {
            margin: 0;
            background: var(--bg-canvas);
            color: var(--ink);
            font-family: "Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            min-height: 100vh;
        }
        .app-shell {
            display: flex;
            min-height: 100vh;
        }
        .left-rail {
            width: 58px;
            flex-shrink: 0;
            background: var(--rail-bg);
            border-right: 1px solid #dcdcdc;
            display: flex;
            flex-direction: column;
            align-items: center;
            padding-top: 14px;
            gap: 14px;
            position: sticky;
            top: 0;
            height: 100vh;
            z-index: 25;
        }
        .rail-icon-btn {
            width: 40px;
            height: 40px;
            border-radius: 10px;
            border: 1.5px solid transparent;
            background: transparent;
            color: var(--ink);
            display: inline-flex;
            align-items: center;
            justify-content: center;
            cursor: pointer;
            font-size: 17px;
            font-weight: 700;
            transition: background 0.12s ease, border-color 0.12s ease;
        }
        .rail-icon-btn:hover {
            background: #f0f0f0;
            border-color: #d4d4d4;
        }
        .rail-icon-btn.active {
            background: #141414;
            color: #ffffff;
            border-color: #141414;
            box-shadow: 2px 2px 0px rgba(0, 0, 0, 0.25);
        }
        .main-pane {
            flex: 1;
            min-width: 0;
            padding: 14px 16px 36px;
            max-width: 920px;
            margin: 0 auto;
        }
        .topbar-strip {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
            margin-bottom: 12px;
            flex-wrap: wrap;
        }
        .brand-cluster {
            display: flex;
            align-items: center;
            gap: 8px;
        }
        .brand-badge {
            background: #ffffff;
            color: var(--ink);
            border: 2px solid var(--border-ink);
            border-radius: 10px;
            padding: 5px 10px;
            font-weight: 900;
            font-size: 11px;
            letter-spacing: 0.6px;
            box-shadow: var(--shadow-sm);
            font-family: monospace;
        }
        .console-pill-label {
            font-size: 11px;
            font-family: monospace;
            font-weight: 700;
            color: var(--muted);
            background: #ffffff;
            border: 1.5px solid #d4d4d4;
            border-radius: 8px;
            padding: 4px 8px;
        }
        .menu-3dot-btn {
            display: inline-flex;
            flex-direction: column;
            align-items: center;
            justify-content: center;
            gap: 3px;
            width: 34px;
            height: 32px;
            border-radius: 8px;
            background: #ffffff;
            border: 1.5px solid var(--border-ink);
            box-shadow: var(--shadow-sm);
            cursor: pointer;
        }
        .menu-3dot-btn span {
            width: 4px;
            height: 4px;
            border-radius: 50%;
            background: var(--ink);
        }
        .top-actions-row {
            display: flex;
            align-items: center;
            gap: 6px;
            flex-wrap: wrap;
        }
        .nb-btn {
            border: 2px solid var(--border-ink);
            border-radius: 9px;
            background: #ffffff;
            color: var(--ink);
            font-weight: 800;
            font-size: 11px;
            letter-spacing: 0.4px;
            text-transform: uppercase;
            padding: 6px 10px;
            cursor: pointer;
            box-shadow: var(--shadow-sm);
            font-family: monospace;
        }
        .nb-btn:hover { transform: translate(-1px, -1px); box-shadow: 3px 3px 0px #0c0c0c; }
        .nb-btn-dark { background: #111111; color: #ffffff; }
        .nb-btn-red { background: #dc2626; color: #ffffff; }
        .console-drawer {
            display: none;
            background: #ffffff;
            border: 2px solid var(--border-ink);
            border-radius: 14px;
            padding: 12px 14px;
            margin-bottom: 14px;
            box-shadow: var(--shadow-hard);
        }
        .console-drawer.open { display: block; }
        .console-drawer-title {
            font-size: 11px;
            font-weight: 800;
            font-family: monospace;
            text-transform: uppercase;
            margin-bottom: 8px;
        }
        .console-list { display: flex; flex-wrap: wrap; gap: 8px; }
        .console-chip-wrap {
            display: inline-flex;
            align-items: center;
            gap: 5px;
            border: 1.5px solid var(--border-ink);
            border-radius: 9px;
            background: #fafafa;
            padding: 4px 8px;
            box-shadow: var(--shadow-sm);
        }
        .console-chip-wrap.active { background: #ecABHIf5; border-color: #15803d; }
        .console-chip-btn {
            background: transparent;
            border: none;
            font-family: monospace;
            font-size: 11px;
            font-weight: 700;
            cursor: pointer;
            color: var(--ink);
        }
        .console-del-btn {
            background: #fee2e2;
            border: 1px solid #dc2626;
            color: #b91c1c;
            border-radius: 5px;
            padding: 1px 6px;
            font-size: 10px;
            font-weight: 800;
            cursor: pointer;
        }
        .kpi-grid {
            display: grid;
            grid-template-columns: repeat(2, minmax(0, 1fr));
            gap: 12px;
            margin-bottom: 18px;
        }
        .kpi-card {
            background: var(--card-bg);
            border: 2px solid var(--border-ink);
            border-radius: 16px;
            padding: 13px 16px;
            box-shadow: var(--shadow-hard);
        }
        .kpi-label {
            font-size: 11px;
            font-weight: 700;
            letter-spacing: 0.7px;
            color: #525252;
            text-transform: uppercase;
            font-family: monospace;
        }
        .kpi-value {
            margin-top: 6px;
            font-size: 26px;
            font-weight: 900;
            color: var(--ink);
            line-height: 1.1;
            font-variant-numeric: tabular-nums;
        }
        .kpi-value-sm {
            font-size: 19px;
            letter-spacing: 0.4px;
            font-family: monospace;
        }
        .section-head-row {
            display: flex;
            align-items: baseline;
            justify-content: space-between;
            gap: 10px;
            flex-wrap: wrap;
            margin-bottom: 10px;
        }
        .section-title {
            margin: 0;
            font-size: 23px;
            font-weight: 900;
            letter-spacing: -0.4px;
            color: var(--ink);
        }
        .section-sub {
            font-size: 11px;
            font-weight: 700;
            letter-spacing: 0.7px;
            color: #6b6b6b;
            text-transform: uppercase;
            font-family: monospace;
        }
        .search-add-row {
            display: flex;
            align-items: center;
            gap: 10px;
            margin-bottom: 16px;
        }
        .search-input {
            flex: 1;
            min-width: 0;
            height: 46px;
            background: #ffffff;
            border: 2px solid var(--border-ink);
            border-radius: 12px;
            padding: 0 14px;
            font-size: 14px;
            color: var(--ink);
            box-shadow: var(--shadow-sm);
            outline: none;
        }
        .add-id-btn {
            width: 68px;
            height: 54px;
            flex-shrink: 0;
            background: #ffffff;
            border: 2px solid var(--border-ink);
            border-radius: 14px;
            box-shadow: var(--shadow-hard);
            cursor: pointer;
            display: flex;
            flex-direction: column;
            align-items: center;
            justify-content: center;
            color: var(--ink);
            font-weight: 900;
            font-size: 11px;
            line-height: 1.1;
        }
        .add-id-btn .plus-sign { font-size: 17px; line-height: 1; }
        .id-cards-stack {
            display: flex;
            flex-direction: column;
            gap: 16px;
        }
        .id-card {
            background: var(--card-bg);
            border: 2px solid var(--border-ink);
            border-radius: 18px;
            padding: 14px 16px 12px;
            box-shadow: var(--shadow-hard);
        }
        .id-card-top {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
            flex-wrap: wrap;
        }
        .id-status-left {
            display: flex;
            align-items: center;
            gap: 8px;
            font-family: monospace;
            font-size: 12px;
            font-weight: 700;
            color: #444444;
        }
        .status-dot {
            width: 9px;
            height: 9px;
            border-radius: 50%;
            background: var(--live-dot);
            display: inline-block;
        }
        .status-dot.stopped { background: #9ca3af; }
        .id-handle-tag {
            background: #f3f4f6;
            border: 1px solid #d1d5db;
            border-radius: 6px;
            padding: 2px 6px;
            font-size: 11px;
            font-weight: 800;
            color: #111111;
        }
        .id-card-actions {
            display: flex;
            align-items: center;
            gap: 6px;
            flex-wrap: wrap;
        }
        .card-stop-btn {
            background: #0c0c0c;
            color: #ffffff;
            border: 1.5px solid #0c0c0c;
            border-radius: 8px;
            padding: 6px 11px;
            font-size: 11px;
            font-weight: 800;
            letter-spacing: 0.5px;
            text-transform: uppercase;
            cursor: pointer;
            font-family: monospace;
        }
        .card-start-btn {
            background: #16a34a;
            color: #ffffff;
            border: 1.5px solid #0c0c0c;
            border-radius: 8px;
            padding: 6px 11px;
            font-size: 11px;
            font-weight: 800;
            letter-spacing: 0.5px;
            text-transform: uppercase;
            cursor: pointer;
            font-family: monospace;
        }
        .card-mini-btn {
            background: #ffffff;
            color: var(--ink);
            border: 1.5px solid #222222;
            border-radius: 8px;
            padding: 6px 10px;
            font-size: 11px;
            font-weight: 800;
            text-transform: uppercase;
            cursor: pointer;
            font-family: monospace;
        }
        .card-del-btn {
            width: 30px;
            height: 28px;
            background: #ffffff;
            color: var(--red-bad);
            border: 1.5px solid #222222;
            border-radius: 8px;
            font-size: 13px;
            font-weight: 900;
            cursor: pointer;
            display: inline-flex;
            align-items: center;
            justify-content: center;
        }
        .card-caret-row {
            text-align: center;
            color: #525252;
            font-size: 10px;
            margin: 4px 0 8px;
        }
        .metrics-strip {
            display: grid;
            grid-template-columns: repeat(5, minmax(0, 1fr));
            border-top: 1px solid #e5e5e5;
            border-bottom: 1px solid #e5e5e5;
            padding: 8px 0;
            margin-bottom: 10px;
            text-align: center;
        }
        .metric-cell {
            border-right: 1px solid #ececec;
            padding: 2px 4px;
        }
        .metric-cell:last-child { border-right: none; }
        .metric-num {
            font-size: 15px;
            font-weight: 900;
            font-family: monospace;
            line-height: 1.2;
        }
        .c-green { color: var(--green-ok); }
        .c-red { color: var(--red-bad); }
        .c-purple { color: var(--purple-val); }
        .c-amber { color: var(--amber-val); }
        .metric-lbl {
            font-size: 9px;
            font-weight: 700;
            color: #6b6b6b;
            text-transform: uppercase;
            margin-top: 2px;
            font-family: monospace;
        }
        .gcs-row {
            display: flex;
            align-items: center;
            gap: 8px;
            margin-bottom: 8px;
        }
        .gcs-key {
            font-size: 11px;
            font-weight: 800;
            color: #525252;
            min-width: 68px;
            font-family: monospace;
            text-transform: uppercase;
        }
        .gcs-pill {
            flex: 1;
            min-width: 0;
            background: #f3f4f6;
            border: 1px solid #e5e7eb;
            border-radius: 7px;
            padding: 5px 9px;
            font-size: 12px;
            font-family: monospace;
            color: #111111;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }
        .meta-kv-row {
            display: flex;
            align-items: center;
            gap: 8px;
            font-size: 12px;
            margin-bottom: 4px;
            font-family: monospace;
        }
        .meta-kv-label {
            min-width: 68px;
            font-size: 10px;
            font-weight: 800;
            color: #6b6b6b;
            text-transform: uppercase;
        }
        .meta-kv-val { color: #222222; font-weight: 600; }
        .card-foot-note {
            border-top: 1px solid #eeeeee;
            margin-top: 8px;
            padding-top: 7px;
            font-size: 11px;
            font-family: monospace;
            color: #525252;
            font-weight: 700;
        }
        .empty-ids-box {
            background: #ffffff;
            border: 2px solid var(--border-ink);
            border-radius: 16px;
            padding: 18px;
            text-align: center;
            box-shadow: var(--shadow-hard);
            font-size: 13px;
            color: #444444;
        }
        .quick-engines-bar {
            margin-top: 18px;
            background: #ffffff;
            border: 2px solid var(--border-ink);
            border-radius: 16px;
            padding: 14px;
            box-shadow: var(--shadow-hard);
        }
        .quick-engines-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
            gap: 8px;
            margin-top: 10px;
        }
        #engine-view {
            display: none;
            background: #ffffff;
            border: 2px solid var(--border-ink);
            border-radius: 18px;
            padding: 16px;
            box-shadow: var(--shadow-hard);
        }
        .panel-title {
            font-size: 13px;
            font-weight: 900;
            text-transform: uppercase;
            letter-spacing: 0.6px;
            color: var(--ink);
            font-family: monospace;
            margin-bottom: 12px;
        }
        .form-group { margin-bottom: 12px; }
        label {
            display: block;
            font-size: 11px;
            font-weight: 800;
            color: #333333;
            margin-bottom: 5px;
            font-family: monospace;
            text-transform: uppercase;
        }
        input, select, textarea {
            width: 100%;
            padding: 9px 11px;
            background: #fafafa;
            border: 2px solid var(--border-ink);
            color: var(--ink);
            border-radius: 9px;
            font-size: 12px;
            outline: none;
            font-family: inherit;
        }
        .default-preview-box {
            background: #f9fafb;
            border: 1.5px dashed #111111;
            border-radius: 9px;
            padding: 9px 11px;
            font-size: 11px;
            font-family: monospace;
            color: #111111;
            white-space: pre-wrap;
            word-break: break-word;
        }
        .checkbox-grid {
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
            background: #fafafa;
            border: 2px solid var(--border-ink);
            border-radius: 9px;
            padding: 9px;
        }
        .checkbox-item {
            display: inline-flex;
            align-items: center;
            gap: 6px;
            margin: 0;
            font-size: 12px;
            font-weight: 700;
            color: var(--ink);
            cursor: pointer;
            text-transform: none;
        }
        .checkbox-item input { width: auto; margin: 0; }
        #execution-buttons-wrapper { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 14px; }
        #engine-console-box {
            margin-top: 16px;
            border-top: 2px solid var(--border-ink);
            padding-top: 14px;
            display: none;
        }
        .engine-terminal {
            background: #111111;
            color: #f5f5f5;
            border: 2px solid #0c0c0c;
            border-radius: 10px;
            padding: 10px;
            height: 220px;
            overflow-y: auto;
            font-family: monospace;
            font-size: 11px;
        }
        .log-line { padding: 5px 7px; border-bottom: 1px solid rgba(255, 255, 255, 0.1); word-break: break-word; }
        .log-line.info { color: #f3f4f6; }
        .log-line.success { color: #4ade80; }
        .log-line.warning { color: #fbbf24; }
        .log-line.error { color: #f87171; font-weight: 700; }
    </style>
</head>
<body>
<div class="app-shell">
    <aside class="left-rail" aria-label="Quick Navigation">
        <button type="button" id="rail-hub" class="rail-icon-btn active" title="Hub" onclick="window.apSwitchView('dashboard')">🖥️</button>
        <button type="button" id="rail-search" class="rail-icon-btn" title="Search IDs" onclick="window.apFocusSearch()">🔍</button>
        <button type="button" id="rail-api" class="rail-icon-btn" title="Insta API DM" onclick="window.apOpenEngine('insta_api')">💬</button>
        <button type="button" id="rail-add" class="rail-icon-btn" title="Add ID" onclick="window.apOpenEngine('auth')">＋</button>
    </aside>

    <main class="main-pane">
        <div class="topbar-strip">
            <div class="brand-cluster">
                <span class="brand-badge">AP // 𝘼𝘽𝙐𝙎𝙄𝙑𝙀</span>
                <span class="console-pill-label" id="active-console-badge">__CONSOLE_ID__</span>
                <button type="button" id="btn-drawer-toggle" class="menu-3dot-btn" title="My Consoles" aria-label="My Consoles" onclick="window.apToggleDrawer()">
                    <span></span>
                    <span></span>
                    <span></span>
                </button>
            </div>
            <div class="top-actions-row">
                <button type="button" class="nb-btn" onclick="window.apSwitchView('dashboard')">Hub</button>
                <button type="button" class="nb-btn nb-btn-dark" onclick="window.apOpenEngine('auth')">+ Login ID</button>
                <button type="button" class="nb-btn nb-btn-red" onclick="window.apNewConsole()">New Console</button>
            </div>
        </div>

        <div id="console-drawer" class="console-drawer">
            <div class="console-drawer-title">Your Private Consoles (Only Visible to You)</div>
            <div id="saved-consoles-list" class="console-list"></div>
        </div>

        <div id="dashboard-view">
            <div class="kpi-grid">
                <div class="kpi-card">
                    <div class="kpi-label">TOTAL IDS</div>
                    <div class="kpi-value" id="stat-logged-count">0</div>
                </div>
                <div class="kpi-card">
                    <div class="kpi-label">ACTIVE IDS</div>
                    <div class="kpi-value" id="stat-running-count">0</div>
                </div>
                <div class="kpi-card">
                    <div class="kpi-label">UPTIME</div>
                    <div class="kpi-value kpi-value-sm" id="panel-clock-uptime">00:00:00</div>
                </div>
                <div class="kpi-card">
                    <div class="kpi-label">VERSION</div>
                    <div class="kpi-value kpi-value-sm">INSTAGRAM</div>
                </div>
            </div>

            <div class="section-head-row">
                <h2 class="section-title">Instagram IDs</h2>
                <span class="section-sub">YOUR IDS ARE SHOWN HERE</span>
            </div>

            <div class="search-add-row">
                <input type="text" id="idSearchInput" class="search-input" placeholder="Search ID..." oninput="window.apRenderIdCards()">
                <button type="button" class="add-id-btn" title="Add ID" onclick="window.apOpenEngine('auth')">
                    <span class="plus-sign">+</span>
                    <span>ADD</span>
                    <span>ID</span>
                </button>
            </div>

            <div id="instagram-ids-container" class="id-cards-stack"></div>

            <div class="quick-engines-bar">
                <div class="section-sub">ENGINES</div>
                <div class="quick-engines-grid">
                    <button type="button" class="nb-btn" onclick="window.apOpenEngine('auth')">🔐 ID Login</button>
                    <button type="button" class="nb-btn" onclick="window.apOpenEngine('insta_api')">💬 Insta API DM</button>
                    <button type="button" class="nb-btn" onclick="window.apOpenEngine('photo')">📸 Photo Sender</button>
                    <button type="button" class="nb-btn" onclick="window.apOpenEngine('gcpfp')">🖼️ GCPFP</button>
                    <button type="button" class="nb-btn" onclick="window.apOpenEngine('gcnc')">🔒 GCNC Lock</button>
                    <button type="button" class="nb-btn" onclick="window.apOpenEngine('gc_creator')">👥 GC Creator</button>
                </div>
            </div>
        </div>

        <div id="engine-view">
            <div class="panel-title" id="engine-view-title">⚙️ Engine Configuration</div>
            <div id="account-selector-wrapper" class="form-group">
                <label>🎯 Target Logged-In IDs</label>
                <div class="checkbox-grid"></div>
            </div>
            <div id="engine-form-content"></div>
            <div id="execution-buttons-wrapper">
                <button type="button" id="btn-start-engine" class="nb-btn nb-btn-dark" onclick="window.apRunEngine('start')">▶ Start Engine</button>
                <button type="button" id="btn-halt-engine" class="nb-btn nb-btn-red" onclick="window.apRunEngine('halt')">■ Halt Engine</button>
                <button type="button" id="btn-back-hub" class="nb-btn" onclick="window.apSwitchView('dashboard')">← Back to Hub</button>
            </div>
            <div id="engine-console-box">
                <div class="panel-title" id="engine-console-title">🖥️ Engine Console</div>
                <div id="engine-terminal" class="engine-terminal"></div>
            </div>
        </div>
    </main>
</div>

<script>
(function() {
    const DEFAULT_TEMPLATE = `{target} > Kɪ Bʜᴇɴ Kᴏ Nᴀɴɢɪ Kʀᴋᴇ { Aʙʜɪ✘Pʀᴀᴛɪᴋ } Cʜᴏᴅᴇ >^° 😎 -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------{target} > Kɪ Mᴀᴀ Cʜᴏᴅɴᴇ { ƛƁƲƧƖƔЄ } Kᴇ Bʜɢᴡᴀɴ Aᴀʏᴇ Hᴀɪ >^° 😎`;

    function getCookie(name) {
        const match = document.cookie.match(new RegExp('(^| )' + name + '=([^;]+)'));
        return match ? decodeURIComponent(match[2]) : '';
    }

    function setCookie(name, val) {
        const secure = window.location.protocol === 'https:' ? '; Secure' : '';
        document.cookie = name + '=' + encodeURIComponent(val) + '; max-age=' + (60 * 60 * 24 * 60) + '; path=/; SameSite=Lax' + secure;
        try {
            window.localStorage.setItem(name, val);
        } catch (err) {}
    }

    function readPersistedId(name, fallback) {
        const cVal = getCookie(name);
        if (cVal) return cVal;
        try {
            const lsVal = window.localStorage.getItem(name);
            if (lsVal) {
                setCookie(name, lsVal);
                return lsVal;
            }
        } catch (err) {}
        return fallback;
    }

    const serverConsoleId = '__CONSOLE_ID__';
    const consoleId = readPersistedId('pt_console_id', serverConsoleId || 'PT_CONSOLE');
    setCookie('pt_console_id', consoleId);

    let panelUptimeSec = 0;
    let currentEngine = '';
    window.currentNodesData = [];
    const channelLogs = {
        auth: [],
        insta_api: [],
        photo: [],
        gcpfp: [],
        gcnc: [],
        gc_creator: [],
        nodes: []
    };

    function renderOwnedConsoles(serverConsoles) {
        const container = document.getElementById('saved-consoles-list');
        if (!container) return;
        const ownedList = Array.isArray(serverConsoles) ? serverConsoles : [];
        container.innerHTML = '';
        if (!ownedList.length) {
            container.innerHTML = '<span style="font-size:11px; color:#666;">No consoles found for your session.</span>';
            return;
        }
        ownedList.forEach(item => {
            const cid = item.console_id;
            const isActive = cid === consoleId;
            const badge = item.running_count ? ` • ${item.running_count} LIVE` : '';
            const wrap = document.createElement('div');
            wrap.className = 'console-chip-wrap' + (isActive ? ' active' : '');

            const chipBtn = document.createElement('button');
            chipBtn.type = 'button';
            chipBtn.className = 'console-chip-btn';
            chipBtn.textContent = `🗂️ ${cid}${badge}`;
            chipBtn.addEventListener('click', function() {
                setCookie('pt_console_id', cid);
                window.location.reload();
            });

            const delBtn = document.createElement('button');
            delBtn.type = 'button';
            delBtn.className = 'console-del-btn';
            delBtn.title = 'Remove Console';
            delBtn.textContent = '✕';
            delBtn.addEventListener('click', function(ev) {
                ev.stopPropagation();
                deleteConsole(cid);
            });

            wrap.appendChild(chipBtn);
            wrap.appendChild(delBtn);
            container.appendChild(wrap);
        });
    }

    function deleteConsole(targetId) {
        fetch('/api/delete_console', {
            method: 'POST',
            credentials: 'same-origin',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({ console_id: targetId })
        })
        .then(r => r.json())
        .then(res => {
            if (res && res.active_console_id) {
                setCookie('pt_console_id', res.active_console_id);
            }
            window.location.reload();
        })
        .catch(() => window.location.reload());
    }

    function toggleConsoleDrawer() {
        const drawer = document.getElementById('console-drawer');
        if (!drawer) return;
        drawer.classList.toggle('open');
        if (drawer.classList.contains('open')) {
            fetch('/api/state', { credentials: 'same-origin' })
                .then(r => r.json())
                .then(applyState)
                .catch(() => renderOwnedConsoles([]));
        }
    }

    function createNewConsole() {
        fetch('/api/new_console', { method: 'POST', credentials: 'same-origin' })
            .then(r => r.json())
            .then(res => {
                if (res && res.console_id) {
                    setCookie('pt_console_id', res.console_id);
                }
                window.location.reload();
            })
            .catch(() => window.location.reload());
    }

    function formatClockHMS(totalSec) {
        const s = Math.max(0, Math.floor(Number(totalSec) || 0));
        const hrs = String(Math.floor(s / 3600)).padStart(2, '0');
        const mins = String(Math.floor((s % 3600) / 60)).padStart(2, '0');
        const secs = String(s % 60).padStart(2, '0');
        return `${hrs}:${mins}:${secs}`;
    }

    function updateClockDisplay() {
        const el = document.getElementById('panel-clock-uptime');
        if (el) el.innerText = formatClockHMS(panelUptimeSec);
    }

    setInterval(function() {
        panelUptimeSec += 1;
        updateClockDisplay();
    }, 1000);

    function getEngineLabel(engineType) {
        const labels = {
            auth: '🔐 ID Login Engine',
            nodes: '👥 Managed Accounts Matrix',
            insta_api: '💬 Insta API DM Engine',
            photo: '📸 Photo Sender Engine',
            gcpfp: '🖼️ GCPFP Changer Engine',
            gcnc: '🔒 GCNC Group Title Lock',
            gc_creator: '👥 GC Creator Engine'
        };
        return labels[engineType] || '⚙️ Engine Configuration';
    }

    function appendChannelLog(channel, entry) {
        const ch = channelLogs[channel] ? channel : 'insta_api';
        channelLogs[ch].unshift(entry);
        if (channelLogs[ch].length > 250) {
            channelLogs[ch].length = 250;
        }
        if (currentEngine === ch && currentEngine !== 'auth') {
            renderCurrentEngineConsole();
        }
    }

    function renderCurrentEngineConsole() {
        const box = document.getElementById('engine-console-box');
        const titleEl = document.getElementById('engine-console-title');
        const termEl = document.getElementById('engine-terminal');
        if (!box || !termEl) return;

        if (!currentEngine || currentEngine === 'auth') {
            box.style.display = 'none';
            return;
        }
        box.style.display = 'block';
        if (titleEl) {
            titleEl.innerText = `🖥️ ${getEngineLabel(currentEngine)} Console`;
        }
        const entries = channelLogs[currentEngine] || [];
        if (!entries.length) {
            termEl.innerHTML = '<div class="log-line info">Waiting for live logs for this engine...</div>';
            return;
        }
        termEl.innerHTML = entries.map(d =>
            `<div class="log-line ${d.level || 'info'}">[${d.timestamp}] [${d.node}] ${d.message}</div>`
        ).join('');
    }

    function switchView(viewName) {
        const dash = document.getElementById('dashboard-view');
        const eng = document.getElementById('engine-view');
        const railHub = document.getElementById('rail-hub');
        const railApi = document.getElementById('rail-api');
        if (viewName === 'dashboard') {
            currentEngine = '';
            if (dash) dash.style.display = 'block';
            if (eng) eng.style.display = 'none';
            if (railHub) railHub.classList.add('active');
            if (railApi) railApi.classList.remove('active');
            renderIdCards();
        } else {
            if (dash) dash.style.display = 'none';
            if (eng) eng.style.display = 'block';
            if (railHub) railHub.classList.remove('active');
        }
    }

    function focusSearch() {
        switchView('dashboard');
        const inp = document.getElementById('idSearchInput');
        if (inp) {
            inp.focus();
            inp.scrollIntoView({ behavior: 'smooth', block: 'center' });
        }
    }

    function toggleLoginMode() {
        const modeEl = document.getElementById('loginModeSelect');
        const sessGroup = document.getElementById('sessionFieldGroup');
        const idpGroup = document.getElementById('idpFieldGroup');
        if (!modeEl) return;
        if (sessGroup) sessGroup.style.display = modeEl.value === 'session' ? 'block' : 'none';
        if (idpGroup) idpGroup.style.display = modeEl.value === 'idp' ? 'block' : 'none';
    }

    function toggleApiScope() {
        const scopeEl = document.getElementById('apiScopeSelect');
        const singleFields = document.getElementById('singleGcFields');
        if (!scopeEl || !singleFields) return;
        singleFields.style.display = scopeEl.value === 'single' ? 'block' : 'none';
    }

    function toggleEngineScope(selectId, threadGroupId) {
        const sel = document.getElementById(selectId);
        const grp = document.getElementById(threadGroupId);
        if (!sel || !grp) return;
        grp.style.display = sel.value === 'multi' ? 'none' : 'block';
    }

    function applyState(state) {
        if (!state) return;
        const logged = document.getElementById('stat-logged-count');
        const running = document.getElementById('stat-running-count');
        if (logged) logged.innerText = state.logged_count;
        if (running) running.innerText = state.running_count;
        if (typeof state.panel_uptime_sec === 'number') {
            panelUptimeSec = state.panel_uptime_sec;
            updateClockDisplay();
        }
        window.currentNodesData = state.nodes || [];
        renderNodeCheckboxes();
        renderIdCards();
        renderOwnedConsoles(state.consoles || []);
    }

    function renderNodeCheckboxes(preselectNode) {
        const box = document.querySelector('#account-selector-wrapper .checkbox-grid');
        if (!box) return;
        if (!window.currentNodesData.length) {
            box.innerHTML = '<span style="font-size:12px; color:#555;">No IDs logged in yet. Click + ADD ID to login.</span>';
            return;
        }
        box.innerHTML = window.currentNodesData.map(n => {
            const checked = preselectNode ? (n.node === preselectNode ? 'checked' : '') : 'checked';
            return `<label class="checkbox-item"><input type="checkbox" name="node_select" value="${n.node}" ${checked}> @${n.node}</label>`;
        }).join('');
    }

    function renderIdCards() {
        const container = document.getElementById('instagram-ids-container');
        if (!container) return;
        const searchEl = document.getElementById('idSearchInput');
        const query = (searchEl && searchEl.value ? searchEl.value : '').trim().toLowerCase();
        const list = (window.currentNodesData || []).filter(n => !query || String(n.node || '').toLowerCase().includes(query));

        if (!list.length) {
            container.innerHTML = '<div class="empty-ids-box">No Instagram IDs shown yet. Click <b>+ ADD ID</b> to log in an account.</div>';
            return;
        }

        container.innerHTML = list.map(n => {
            const isLive = n.status === 'LIVE';
            const dotClass = isLive ? 'status-dot' : 'status-dot stopped';
            const timerText = n.timer_hms || '00:00:00';
            const actionBtnHtml = isLive
                ? `<button type="button" class="card-stop-btn" onclick="window.apNodeQuickAction('halt', '${n.node}')">■ STOP</button>`
                : `<button type="button" class="card-start-btn" onclick="window.apNodeQuickAction('start', '${n.node}')">▶ START</button>`;

            return `
                <article class="id-card">
                    <div class="id-card-top">
                        <div class="id-status-left">
                            <span class="${dotClass}"></span>
                            <span>${timerText}</span>
                            <span class="id-handle-tag">@${n.node}</span>
                        </div>
                        <div class="id-card-actions">
                            ${actionBtnHtml}
                            <button type="button" class="card-mini-btn" onclick="window.apOpenNodeLogs('${n.node}')">LOGS</button>
                            <button type="button" class="card-mini-btn" onclick="window.apEditNode('${n.node}')">EDIT</button>
                            <button type="button" class="card-del-btn" title="Remove ID" onclick="window.apRemoveNode('${n.node}')">✕</button>
                        </div>
                    </div>
                    <div class="card-caret-row">▲</div>
                    <div class="metrics-strip">
                        <div class="metric-cell">
                            <div class="metric-num c-green">${Number(n.total_dispatched || 0)}</div>
                            <div class="metric-lbl">SENT</div>
                        </div>
                        <div class="metric-cell">
                            <div class="metric-num c-red">${Number(n.failed_count || 0)}</div>
                            <div class="metric-lbl">FAILED</div>
                        </div>
                        <div class="metric-cell">
                            <div class="metric-num c-purple">${Number(n.nc_done || 0)}</div>
                            <div class="metric-lbl">NC DONE</div>
                        </div>
                        <div class="metric-cell">
                            <div class="metric-num c-red">${Number(n.nc_fail || 0)}</div>
                            <div class="metric-lbl">NC FAIL</div>
                        </div>
                        <div class="metric-cell">
                            <div class="metric-num c-amber">${n.gcs_count || '0 / 0'}</div>
                            <div class="metric-lbl">GCS</div>
                        </div>
                    </div>
                    <div class="gcs-row">
                        <span class="gcs-key">GCS</span>
                        <span class="gcs-pill">${n.active_gcs || 'Standby • Ready for task'}</span>
                    </div>
                    <div class="meta-kv-row">
                        <span class="meta-kv-label">DELAY</span>
                        <span class="meta-kv-val">${n.delay_label || '15s'}</span>
                    </div>
                    <div class="meta-kv-row">
                        <span class="meta-kv-label">ENGINE</span>
                        <span class="meta-kv-val">${n.engine || 'STANDBY'}</span>
                    </div>
                    <div class="card-foot-note">› ${n.status_note || 'Ready'} ✓</div>
                </article>
            `;
        }).join('');
    }

    async function nodeQuickAction(action, nodeName) {
        const nodeObj = (window.currentNodesData || []).find(item => item.node === nodeName) || {};
        const lastCfg = nodeObj.last_config || {};
        if (action === 'halt') {
            await fetch('/api/run_engine', {
                method: 'POST',
                credentials: 'same-origin',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({ action: 'halt', engine: lastCfg.engine || 'insta_api', nodes: [nodeName] })
            });
            return;
        }
        const payload = {
            action: 'start',
            engine: lastCfg.engine || 'insta_api',
            nodes: [nodeName],
            scope: lastCfg.scope || 'multi',
            thread_id: lastCfg.thread_id || '',
            target_name: lastCfg.target_name || '',
            message_text: lastCfg.message_text || '',
            new_title: lastCfg.new_title || '',
            prefix: lastCfg.prefix || 'GC',
            usernames: lastCfg.usernames ? String(lastCfg.usernames).split(',') : [],
            delay: Number(lastCfg.delay || 15)
        };
        const resp = await fetch('/api/run_engine', {
            method: 'POST',
            credentials: 'same-origin',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify(payload)
        });
        const res = await resp.json();
        if (res.message) alert(res.message);
    }

    function openNodeLogs(nodeName) {
        const nodeObj = (window.currentNodesData || []).find(item => item.node === nodeName) || {};
        const eng = (nodeObj.last_config && nodeObj.last_config.engine) || 'insta_api';
        openEngine(eng, nodeName);
        const box = document.getElementById('engine-console-box');
        if (box) box.style.display = 'block';
    }

    function editNode(nodeName) {
        const nodeObj = (window.currentNodesData || []).find(item => item.node === nodeName) || {};
        const cfg = nodeObj.last_config || {};
        const eng = cfg.engine || 'insta_api';
        openEngine(eng, nodeName);
        if (eng === 'insta_api') {
            const scopeEl = document.getElementById('apiScopeSelect');
            const tidEl = document.getElementById('threadId');
            const msgEl = document.getElementById('messageBoxText');
            const delEl = document.getElementById('apiDelay');
            if (scopeEl && cfg.scope) { scopeEl.value = cfg.scope; toggleApiScope(); }
            if (tidEl && cfg.thread_id) tidEl.value = cfg.thread_id;
            if (msgEl && cfg.message_text) msgEl.value = cfg.message_text;
            if (delEl && cfg.delay) delEl.value = cfg.delay;
        }
    }

    function removeNode(nodeName) {
        fetch('/api/remove_node', {
            method: 'POST',
            credentials: 'same-origin',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({node: nodeName})
        });
    }

    function updateDefaultPreview() {
        const targetInput = document.getElementById('defaultTargetName');
        const previewEl = document.getElementById('defaultTextPreview');
        if (!previewEl) return;
        const tVal = (targetInput && targetInput.value.trim()) ? targetInput.value.trim() : 'TARGET';
        previewEl.textContent = DEFAULT_TEMPLATE.split('{target}').join(tVal);
    }

    function toggleMsgSource() {
        const srcEl = document.getElementById('msgSourceSelect');
        if (!srcEl) return;
        const src = srcEl.value;
        const pasteBox = document.getElementById('msgPasteGroup');
        const fileBox = document.getElementById('msgFileGroup');
        const defaultBox = document.getElementById('msgDefaultGroup');
        if (pasteBox) pasteBox.style.display = src === 'paste' ? 'block' : 'none';
        if (fileBox) fileBox.style.display = src === 'file' ? 'block' : 'none';
        if (defaultBox) defaultBox.style.display = src === 'default' ? 'block' : 'none';
        if (src === 'default') updateDefaultPreview();
    }

    function handleTxtUpload(inputEl) {
        const statusEl = document.getElementById('txtFileStatus');
        const areaEl = document.getElementById('messageBoxText');
        if (!inputEl || !inputEl.files || !inputEl.files[0]) return;
        const file = inputEl.files[0];
        const reader = new FileReader();
        reader.onload = function(evt) {
            if (areaEl) areaEl.value = evt.target.result || '';
            if (statusEl) statusEl.innerText = `Loaded ${file.name} (${(evt.target.result || '').length} chars)`;
        };
        reader.readAsText(file);
    }

    function readFileAsDataUrl(fileInput) {
        return new Promise((resolve) => {
            if (!fileInput || !fileInput.files || !fileInput.files[0]) {
                resolve({ name: '', dataUrl: '' });
                return;
            }
            const file = fileInput.files[0];
            const reader = new FileReader();
            reader.onload = (evt) => resolve({ name: file.name, dataUrl: evt.target.result || '' });
            reader.onerror = () => resolve({ name: file.name, dataUrl: '' });
            reader.readAsDataURL(file);
        });
    }

    function submitAuth(mode) {
        const payload = {
            login_mode: mode === 'session' ? 'session' : 'idp',
            node_id: document.getElementById('sessUser') ? document.getElementById('sessUser').value : '',
            session_id: document.getElementById('sessString') ? document.getElementById('sessString').value : '',
            username: document.getElementById('idpUser') ? document.getElementById('idpUser').value : '',
            password: document.getElementById('idpPass') ? document.getElementById('idpPass').value : '',
            otp_code: mode === 'idp_step2' && document.getElementById('idpOtp') ? document.getElementById('idpOtp').value : null
        };
        fetch('/api/auth_node', {
            method: 'POST',
            credentials: 'same-origin',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify(payload)
        })
        .then(r => r.json())
        .then(res => {
            if (res.status === 'OTP_REQUIRED') {
                const box = document.getElementById('otpBoxContainer');
                if (box) box.style.display = 'block';
                alert('Verification code required. Enter code and click Step 2.');
            } else if (res.status === 'SUCCESS') {
                alert('Account authenticated.');
                switchView('dashboard');
            } else {
                alert('Login failed. Check logs or credentials.');
            }
        })
        .catch(err => alert('Auth request error: ' + err));
    }

    async function runEngine(action) {
        const selected = Array.from(document.querySelectorAll('input[name="node_select"]:checked')).map(i => i.value);
        if (action === 'start' && !selected.length) {
            alert('Select at least one logged-in ID first.');
            return;
        }
        const payload = { action: action, engine: currentEngine, nodes: selected };
        if (action === 'start') {
            if (currentEngine === 'insta_api') {
                const msgMode = document.getElementById('msgSourceSelect') ? document.getElementById('msgSourceSelect').value : 'paste';
                payload.scope = document.getElementById('apiScopeSelect').value;
                payload.thread_id = document.getElementById('threadId') ? document.getElementById('threadId').value : null;
                if (msgMode === 'default') {
                    payload.target_name = document.getElementById('defaultTargetName') ? document.getElementById('defaultTargetName').value : '';
                    payload.message_text = DEFAULT_TEMPLATE;
                } else {
                    payload.target_name = '';
                    payload.message_text = document.getElementById('messageBoxText') ? document.getElementById('messageBoxText').value : '';
                }
                payload.delay = document.getElementById('apiDelay') ? parseFloat(document.getElementById('apiDelay').value) : 15;
            } else if (currentEngine === 'photo') {
                const fileObj = await readFileAsDataUrl(document.getElementById('photoFile'));
                payload.scope = document.getElementById('photoScopeSelect') ? document.getElementById('photoScopeSelect').value : 'multi';
                payload.filename = fileObj.name || 'photo.jpg';
                payload.file_data_url = fileObj.dataUrl;
                payload.thread_id = document.getElementById('photoThreadId') ? document.getElementById('photoThreadId').value : '';
                payload.delay = parseFloat(document.getElementById('photoDelay').value);
            } else if (currentEngine === 'gcpfp') {
                const fileObj = await readFileAsDataUrl(document.getElementById('pfpFile'));
                payload.scope = document.getElementById('pfpScopeSelect') ? document.getElementById('pfpScopeSelect').value : 'multi';
                payload.filename = fileObj.name || '';
                payload.file_data_url = fileObj.dataUrl;
                payload.thread_id = document.getElementById('pfpThreadId') ? document.getElementById('pfpThreadId').value : '';
                payload.delay = parseFloat(document.getElementById('pfpDelay').value);
            } else if (currentEngine === 'gcnc') {
                payload.scope = document.getElementById('gcncScopeSelect') ? document.getElementById('gcncScopeSelect').value : 'multi';
                payload.thread_id = document.getElementById('gcncThread') ? document.getElementById('gcncThread').value : '';
                payload.new_title = document.getElementById('gcncTitle').value;
                payload.delay = document.getElementById('gcncDelay') ? parseFloat(document.getElementById('gcncDelay').value) : 15;
            } else if (currentEngine === 'gc_creator') {
                payload.prefix = document.getElementById('gcPrefix').value;
                payload.usernames = document.getElementById('gcUsernames').value.split(',');
                payload.delay = parseFloat(document.getElementById('gcDelay').value);
            }
        }
        try {
            const resp = await fetch('/api/run_engine', {
                method: 'POST',
                credentials: 'same-origin',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify(payload)
            });
            const res = await resp.json();
            if (res.message) alert(res.message);
        } catch (err) {
            alert('Engine request failed: ' + err);
        }
    }

    function openEngine(engineType, preselectNode) {
        currentEngine = engineType;
        const titleEl = document.getElementById('engine-view-title');
        const accWrapper = document.getElementById('account-selector-wrapper');
        const execButtons = document.getElementById('execution-buttons-wrapper');
        const contentEl = document.getElementById('engine-form-content');

        if (titleEl) titleEl.innerText = getEngineLabel(engineType);
        if (accWrapper) accWrapper.style.display = (engineType === 'auth') ? 'none' : 'block';
        if (execButtons) execButtons.style.display = (engineType === 'auth') ? 'none' : 'flex';
        switchView('engine');
        renderCurrentEngineConsole();
        renderNodeCheckboxes(preselectNode);

        if (!contentEl) return;

        if (engineType === 'auth') {
            contentEl.innerHTML = `
                <div class="form-group">
                    <label>🔑 Login Method</label>
                    <select id="loginModeSelect" onchange="window.apToggleLoginMode()">
                        <option value="session">🍪 Session ID Cookie String</option>
                        <option value="idp">🔓 Username & Password + Challenge Code</option>
                    </select>
                </div>
                <div id="sessionFieldGroup">
                    <div class="form-group">
                        <label>👤 Username / Label</label>
                        <input type="text" id="sessUser" placeholder="Enter username...">
                    </div>
                    <div class="form-group">
                        <label>🍪 Session ID Cookie String</label>
                        <input type="text" id="sessString" placeholder="Paste sessionid...">
                    </div>
                    <button type="button" id="btn-auth-session" class="nb-btn nb-btn-dark" onclick="window.apSubmitAuth('session')">🔐 Authorize Session</button>
                </div>
                <div id="idpFieldGroup" style="display:none;">
                    <div class="form-group">
                        <label>👤 Username</label>
                        <input type="text" id="idpUser" placeholder="Enter Instagram username...">
                    </div>
                    <div class="form-group">
                        <label>🔑 Password</label>
                        <input type="password" id="idpPass" placeholder="Enter password...">
                    </div>
                    <div id="otpBoxContainer" class="form-group" style="display:none; padding:10px; border:2px solid #d97706; border-radius:9px;">
                        <label style="color:#b45309;">📲 Verification / 2FA Code</label>
                        <input type="text" id="idpOtp" placeholder="Enter code...">
                    </div>
                    <div style="display:flex; gap:8px; margin-top:10px;">
                        <button type="button" id="btn-idp-step1" class="nb-btn nb-btn-dark" style="flex:1;" onclick="window.apSubmitAuth('idp_step1')">1️⃣ Login</button>
                        <button type="button" id="btn-idp-step2" class="nb-btn" style="flex:1;" onclick="window.apSubmitAuth('idp_step2')">2️⃣ Verify Code</button>
                    </div>
                </div>`;
        } else if (engineType === 'insta_api') {
            contentEl.innerHTML = `
                <div class="form-group">
                    <label>📡 Routing Mode</label>
                    <select id="apiScopeSelect" onchange="window.apToggleApiScope()">
                        <option value="multi">🌐 Multi GC (1 GC Every Delay Sec - No Thread Needed)</option>
                        <option value="single">🎯 Single Thread ID</option>
                    </select>
                </div>
                <div id="singleGcFields" style="display:none;">
                    <div class="form-group">
                        <label>🧵 Target Thread ID</label>
                        <input type="text" id="threadId" placeholder="Numeric thread ID...">
                    </div>
                </div>
                <div class="form-group">
                    <label>📝 Message Input Mode</label>
                    <select id="msgSourceSelect" onchange="window.apToggleMsgSource()">
                        <option value="paste">✍️ Paste Message Box (Sends Full Text As Pasted)</option>
                        <option value="default">⚡ Default Text Box (Enter Target Name Only)</option>
                        <option value="file">📄 Upload .txt File</option>
                    </select>
                </div>
                <div id="msgDefaultGroup" class="form-group" style="display:none;">
                    <label>🎯 Target Name (Replaces {target} in Default Text)</label>
                    <input type="text" id="defaultTargetName" placeholder="Enter target name..." oninput="window.apUpdateDefaultPreview()">
                    <div style="margin-top:8px;">
                        <label>📋 Default Text Preview</label>
                        <div id="defaultTextPreview" class="default-preview-box"></div>
                    </div>
                </div>
                <div id="msgFileGroup" class="form-group" style="display:none;">
                    <label>📄 Upload .txt Message File</label>
                    <input type="file" id="msgTxtFile" accept=".txt,text/plain" style="padding:4px;" onchange="window.apHandleTxtUpload(this)">
                    <div id="txtFileStatus" style="font-size:10px; color:#555; margin-top:4px; font-family:monospace;">No .txt file selected.</div>
                </div>
                <div id="msgPasteGroup" class="form-group">
                    <label>💬 Paste Message Box (Sends Full Pasted Block Together)</label>
                    <textarea id="messageBoxText" rows="5" placeholder="Paste your full spam message block here..."></textarea>
                </div>
                <div class="form-group">
                    <label>⏱️ Delay Between Each GC (Seconds)</label>
                    <input type="number" id="apiDelay" step="any" value="15" min="0.5">
                </div>`;
            updateDefaultPreview();
        } else if (engineType === 'photo') {
            contentEl.innerHTML = `
                <div class="form-group">
                    <label>📡 Routing Mode</label>
                    <select id="photoScopeSelect" onchange="window.apToggleEngineScope('photoScopeSelect', 'photoSingleThreadGroup')">
                        <option value="multi">🌐 Multi GC (1 GC Every Delay Sec - No Thread Needed)</option>
                        <option value="single">🎯 Single Thread ID</option>
                    </select>
                </div>
                <div id="photoSingleThreadGroup" class="form-group" style="display:none;">
                    <label>🧵 Target Thread ID</label>
                    <input type="text" id="photoThreadId" placeholder="Numeric thread ID...">
                </div>
                <div class="form-group">
                    <label>📸 Upload .jpeg / .jpg / .png Image</label>
                    <input type="file" id="photoFile" accept=".jpeg,.jpg,.png,image/jpeg,image/png" style="padding:4px;">
                </div>
                <div class="form-group">
                    <label>⏱️ Delay Between Each GC (Seconds)</label>
                    <input type="number" id="photoDelay" step="any" value="15" min="0.5">
                </div>`;
        } else if (engineType === 'gcpfp') {
            contentEl.innerHTML = `
                <div class="form-group">
                    <label>📡 Routing Mode</label>
                    <select id="pfpScopeSelect" onchange="window.apToggleEngineScope('pfpScopeSelect', 'pfpSingleThreadGroup')">
                        <option value="multi">🌐 Multi GC (1 GC Every Delay Sec - No Thread Needed)</option>
                        <option value="single">🎯 Single Group Thread ID</option>
                    </select>
                </div>
                <div id="pfpSingleThreadGroup" class="form-group" style="display:none;">
                    <label>🧵 Target Group Thread ID</label>
                    <input type="text" id="pfpThreadId" placeholder="e.g. 3673421986152071">
                </div>
                <div class="form-group">
                    <label>🖼️ Upload .jpeg / .jpg / .png Image</label>
                    <input type="file" id="pfpFile" accept=".jpeg,.jpg,.png,image/jpeg,image/png" style="padding:4px;">
                </div>
                <div class="form-group">
                    <label>⏱️ Delay Between Each GC (Seconds)</label>
                    <input type="number" id="pfpDelay" step="any" value="15" min="0.5">
                </div>`;
        } else if (engineType === 'gcnc') {
            contentEl.innerHTML = `
                <div class="form-group">
                    <label>📡 Routing Mode</label>
                    <select id="gcncScopeSelect" onchange="window.apToggleEngineScope('gcncScopeSelect', 'gcncSingleThreadGroup')">
                        <option value="multi">🌐 Multi GC (1 GC Every Delay Sec - No Thread Needed)</option>
                        <option value="single">🎯 Single Group Thread ID</option>
                    </select>
                </div>
                <div id="gcncSingleThreadGroup" class="form-group" style="display:none;">
                    <label>🧵 Target Group Thread ID</label>
                    <input type="text" id="gcncThread" placeholder="Numeric group thread ID...">
                </div>
                <div class="form-group">
                    <label>🔒 Group Title (GCNC)</label>
                    <input type="text" id="gcncTitle" placeholder="Enter group title...">
                </div>
                <div class="form-group">
                    <label>⏱️ Delay Between Each GC (Seconds)</label>
                    <input type="number" id="gcncDelay" step="any" value="15" min="0.5">
                </div>`;
        } else if (engineType === 'gc_creator') {
            contentEl.innerHTML = `
                <div class="form-group">
                    <label>🏷️ Group Name Prefix</label>
                    <input type="text" id="gcPrefix" placeholder="Group Prefix...">
                </div>
                <div class="form-group">
                    <label>👥 Usernames to Add (Comma Separated)</label>
                    <input type="text" id="gcUsernames" placeholder="user1, user2...">
                </div>
                <div class="form-group">
                    <label>⏱️ Delay (Seconds)</label>
                    <input type="number" id="gcDelay" step="any" value="8" min="1.5">
                </div>`;
        }
    }

    window.apToggleDrawer = toggleConsoleDrawer;
    window.apSwitchView = switchView;
    window.apFocusSearch = focusSearch;
    window.apOpenEngine = openEngine;
    window.apNewConsole = createNewConsole;
    window.apRunEngine = runEngine;
    window.apNodeQuickAction = nodeQuickAction;
    window.apOpenNodeLogs = openNodeLogs;
    window.apEditNode = editNode;
    window.apSubmitAuth = submitAuth;
    window.apRemoveNode = removeNode;
    window.apToggleLoginMode = toggleLoginMode;
    window.apToggleApiScope = toggleApiScope;
    window.apToggleEngineScope = toggleEngineScope;
    window.apToggleMsgSource = toggleMsgSource;
    window.apUpdateDefaultPreview = updateDefaultPreview;
    window.apHandleTxtUpload = handleTxtUpload;
    window.apRenderIdCards = renderIdCards;

    fetch('/api/state', { credentials: 'same-origin' })
        .then(r => r.json())
        .then(applyState)
        .catch(() => renderIdCards());

    try {
        const sioScript = document.createElement('script');
        sioScript.src = 'https://cdn.socket.io/4.5.4/socket.io.min.js';
        sioScript.onload = function() {
            try {
                if (typeof window.io === 'function') {
                    const socket = window.io({ query: { console_id: consoleId } });
                    socket.on('connect', function() {
                        socket.emit('join_console', { console_id: consoleId });
                        fetch('/api/state', { credentials: 'same-origin' })
                            .then(r => r.json())
                            .then(applyState)
                            .catch(() => {});
                    });
                    socket.on('terminal_log', function(data) {
                        appendChannelLog(data.channel || 'insta_api', data);
                    });
                    socket.on('metrics_update', function(data) {
                        const logged = document.getElementById('stat-logged-count');
                        const running = document.getElementById('stat-running-count');
                        if (logged) logged.innerText = data.logged_count;
                        if (running) running.innerText = data.running_count;
                        if (typeof data.panel_uptime_sec === 'number') {
                            panelUptimeSec = data.panel_uptime_sec;
                            updateClockDisplay();
                        }
                    });
                    socket.on('refresh_nodes_list', function(nodes) {
                        window.currentNodesData = nodes || [];
                        renderNodeCheckboxes();
                        renderIdCards();
                    });
                }
            } catch (err) {}
        };
        sioScript.onerror = function() {};
        document.body.appendChild(sioScript);
    } catch (err) {}
})();
</script>
</body>
</html>
"""


@socketio.on("join_console")
def on_join_console(data):
    data = data or {}
    owner_token = get_or_issue_owner_token()
    requested_id = data.get("console_id") or request.cookies.get(CONSOLE_COOKIE_NAME)
    console_id, _ = console_manager.get_or_create_for_owner(owner_token, requested_id)
    join_room(f"console_{console_id}")


@app.route("/favicon.ico", methods=["GET"])
def favicon():
    return ("", 204)


@app.route("/ping", methods=["GET"])
def ping_keep_alive():
    return jsonify({
        "status": "alive",
        "route": "/ping",
        "timestamp": time.time(),
    }), 200


@app.route("/")
def index():
    owner_token, console_id, _ = get_request_console()
    html = COMBINED_HTML_TEMPLATE.replace("__CONSOLE_ID__", console_id)
    resp = make_response(render_template_string(html))
    return attach_session_cookies(resp, owner_token, console_id)


@app.route("/api/new_console", methods=["POST"])
def api_new_console():
    owner_token = get_or_issue_owner_token()
    new_id, _ = console_manager.create_new_console_for_owner(owner_token)
    resp = make_response(jsonify({"ok": True, "console_id": new_id}))
    return attach_session_cookies(resp, owner_token, new_id)


@app.route("/api/delete_console", methods=["POST"])
def api_delete_console():
    owner_token, active_console_id, _ = get_request_console()
    data = request.get_json(force=True) or {}
    target_id = data.get("console_id", "")
    deleted, next_active_id = console_manager.delete_console_for_owner(owner_token, target_id, active_console_id)
    resp = make_response(jsonify({"ok": deleted, "active_console_id": next_active_id}))
    return attach_session_cookies(resp, owner_token, next_active_id)


@app.route("/api/state", methods=["GET"])
def api_state():
    owner_token, console_id, user_console = get_request_console()
    resp = make_response(
        jsonify(
            {
                "console_id": console_id,
                **user_console.get_metrics(),
                "nodes": user_console.get_matrix_status(),
                "consoles": console_manager.list_consoles_for_owner(owner_token, console_id),
            }
        )
    )
    return attach_session_cookies(resp, owner_token, console_id)


@app.route("/api/auth_node", methods=["POST"])
def api_auth_node():
    owner_token, console_id, user_console = get_request_console()
    data = request.get_json(force=True) or {}
    status = user_console.authenticate_node(
        node_id=data.get("node_id"),
        login_mode=data.get("login_mode", "session"),
        session_id=data.get("session_id"),
        username=data.get("username"),
        password=data.get("password"),
        otp_code=data.get("otp_code"),
    )
    resp = make_response(jsonify({"status": status, "console_id": console_id}))
    return attach_session_cookies(resp, owner_token, console_id)


@app.route("/api/remove_node", methods=["POST"])
def api_remove_node():
    owner_token, console_id, user_console = get_request_console()
    data = request.get_json(force=True) or {}
    user_console.remove_node(data.get("node", ""))
    resp = make_response(jsonify({"status": "success", "console_id": console_id}))
    return attach_session_cookies(resp, owner_token, console_id)


@app.route("/api/run_engine", methods=["POST"])
def api_run_engine():
    owner_token, console_id, user_console = get_request_console()
    data = request.get_json(force=True) or {}
    action = data.get("action")
    engine_type = data.get("engine")
    nodes = data.get("nodes", [])

    if action == "halt":
        for node in nodes or list(user_console.active_nodes.keys()):
            user_console.halt_node(node, engine_type or "general")
        resp = make_response(jsonify({"message": "Halted selected/active engines.", "console_id": console_id}))
        return attach_session_cookies(resp, owner_token, console_id)

    if action == "start":
        if engine_type == "insta_api":
            user_console.start_insta_api_spammer(
                selected_nodes=nodes,
                target_name=data.get("target_name", ""),
                message_text=data.get("message_text", ""),
                scope=data.get("scope", "multi"),
                thread_id=data.get("thread_id"),
                delay=float(data.get("delay") or 15.0),
            )
        elif engine_type == "photo":
            user_console.start_photo_spammer(
                nodes,
                data.get("filename", "photo.jpg"),
                data.get("file_data_url"),
                data.get("thread_id"),
                float(data.get("delay") or 15.0),
                scope=data.get("scope", "multi"),
            )
        elif engine_type == "gcpfp":
            user_console.start_gcpfp_changer(
                nodes,
                data.get("filename"),
                data.get("file_data_url"),
                data.get("thread_id"),
                float(data.get("delay") or 15.0),
                scope=data.get("scope", "multi"),
            )
        elif engine_type == "gcnc":
            user_console.start_gcnc_lock(
                nodes,
                data.get("thread_id", ""),
                data.get("new_title", ""),
                float(data.get("delay") or 15.0),
                scope=data.get("scope", "multi"),
            )
        elif engine_type == "gc_creator":
            user_console.start_gc_creator(
                nodes, data.get("prefix", "GC"), data.get("usernames", []), float(data.get("delay") or 8.0)
            )
        resp = make_response(jsonify({"message": f"Started {engine_type}.", "console_id": console_id}))
        return attach_session_cookies(resp, owner_token, console_id)

    resp = make_response(jsonify({"message": "Unknown command.", "console_id": console_id}))
    return attach_session_cookies(resp, owner_token, console_id)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    socketio.run(app, host="0.0.0.0", port=port, debug=False)
