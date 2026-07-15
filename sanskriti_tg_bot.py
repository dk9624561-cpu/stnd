import os
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass
import json
import sys
import base64
import asyncio
import time
import re
from telethon import TelegramClient, events, Button
from telethon.tl.types import DocumentAttributeVideo
from sanskriti_api import SanskritiAPI
from Crypto.Cipher import AES
import hashlib
import inspect
import logging
import math
from collections import defaultdict
from typing import Optional, List, AsyncGenerator, Union, Awaitable, DefaultDict, Tuple, BinaryIO

from telethon import utils, helpers
from telethon.crypto import AuthKey
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.tl.functions import InvokeWithLayerRequest
from telethon.tl.functions.auth import ExportAuthorizationRequest, ImportAuthorizationRequest
from telethon.tl.functions.upload import GetFileRequest, SaveFilePartRequest, SaveBigFilePartRequest
from telethon.tl.types import (Document, InputFileLocation, InputDocumentFileLocation,
                               InputPeerPhotoFileLocation, InputPhotoFileLocation, TypeInputFile,
                               InputFileBig, InputFile)

log_telethon: logging.Logger = logging.getLogger("telethon")

TypeLocation = Union[Document, InputDocumentFileLocation, InputPeerPhotoFileLocation,
                     InputFileLocation, InputPhotoFileLocation]


class DownloadSender:
    client: TelegramClient
    sender: MTProtoSender
    request: GetFileRequest
    remaining: int
    stride: int

    def __init__(self, client: TelegramClient, sender: MTProtoSender, file: TypeLocation, offset: int, limit: int,
                 stride: int, count: int) -> None:
        self.sender = sender
        self.client = client
        self.request = GetFileRequest(file, offset=offset, limit=limit)
        self.stride = stride
        self.remaining = count

    async def next(self) -> Optional[bytes]:
        if not self.remaining:
            return None
        result = await self.client._call(self.sender, self.request)
        self.remaining -= 1
        self.request.offset += self.stride
        return result.bytes

    def disconnect(self) -> Awaitable[None]:
        return self.sender.disconnect()


class UploadSender:
    client: TelegramClient
    sender: MTProtoSender
    request: Union[SaveFilePartRequest, SaveBigFilePartRequest]
    part_count: int
    stride: int
    previous: Optional[asyncio.Task]
    loop: asyncio.AbstractEventLoop

    def __init__(self, client: TelegramClient, sender: MTProtoSender, file_id: int, part_count: int, big: bool,
                 index: int,
                 stride: int, loop: asyncio.AbstractEventLoop) -> None:
        self.client = client
        self.sender = sender
        self.part_count = part_count
        if big:
            self.request = SaveBigFilePartRequest(file_id, index, part_count, b"")
        else:
            self.request = SaveFilePartRequest(file_id, index, b"")
        self.stride = stride
        self.previous = None
        self.loop = loop

    async def next(self, data: bytes) -> None:
        if self.previous:
            await self.previous
        self.previous = self.loop.create_task(self._next(data))

    async def _next(self, data: bytes) -> None:
        self.request.bytes = data
        log_telethon.debug(f"Sending file part {self.request.file_part}/{self.part_count}"
                           f" with {len(data)} bytes")
        await self.client._call(self.sender, self.request)
        self.request.file_part += self.stride

    async def disconnect(self) -> None:
        if self.previous:
            await self.previous
        return await self.sender.disconnect()


class ParallelTransferrer:
    client: TelegramClient
    loop: asyncio.AbstractEventLoop
    dc_id: int
    senders: Optional[List[Union[DownloadSender, UploadSender]]]
    auth_key: AuthKey
    upload_ticker: int

    def __init__(self, client: TelegramClient, dc_id: Optional[int] = None) -> None:
        self.client = client
        self.loop = self.client.loop
        self.dc_id = dc_id or self.client.session.dc_id
        self.auth_key = (None if dc_id and self.client.session.dc_id != dc_id
                         else self.client.session.auth_key)
        self.senders = None
        self.upload_ticker = 0

    async def _cleanup(self) -> None:
        await asyncio.gather(*[sender.disconnect() for sender in self.senders])
        self.senders = None

    @staticmethod
    def _get_connection_count(file_size: int, max_count: int = 20,
                              full_size: int = 100 * 1024 * 1024) -> int:
        if file_size > full_size:
            return max_count
        return math.ceil((file_size / full_size) * max_count)

    async def _init_download(self, connections: int, file: TypeLocation, part_count: int,
                             part_size: int) -> None:
        minimum, remainder = divmod(part_count, connections)

        def get_part_count() -> int:
            nonlocal remainder
            if remainder > 0:
                remainder -= 1
                return minimum + 1
            return minimum

        self.senders = [
            await self._create_download_sender(file, 0, part_size, connections * part_size,
                                               get_part_count()),
            *await asyncio.gather(
                *[self._create_download_sender(file, i, part_size, connections * part_size,
                                               get_part_count())
                  for i in range(1, connections)])
        ]

    async def _create_download_sender(self, file: TypeLocation, index: int, part_size: int,
                                      stride: int,
                                      part_count: int) -> DownloadSender:
        return DownloadSender(self.client, await self._create_sender(), file, index * part_size, part_size,
                              stride, part_count)

    async def _init_upload(self, connections: int, file_id: int, part_count: int, big: bool
                           ) -> None:
        self.senders = [
            await self._create_upload_sender(file_id, part_count, big, 0, connections),
            *await asyncio.gather(
                *[self._create_upload_sender(file_id, part_count, big, i, connections)
                  for i in range(1, connections)])
        ]

    async def _create_upload_sender(self, file_id: int, part_count: int, big: bool, index: int,
                                    stride: int) -> UploadSender:
        return UploadSender(self.client, await self._create_sender(), file_id, part_count, big, index, stride,
                            loop=self.loop)

    async def _create_sender(self) -> MTProtoSender:
        dc = await self.client._get_dc(self.dc_id)
        sender = MTProtoSender(self.auth_key, loggers=self.client._log)
        await sender.connect(self.client._connection(dc.ip_address, dc.port, dc.id,
                                                     loggers=self.client._log,
                                                     proxy=self.client._proxy))
        if not self.auth_key:
            log_telethon.debug(f"Exporting auth to DC {self.dc_id}")
            auth = await self.client(ExportAuthorizationRequest(self.dc_id))
            self.client._init_request.query = ImportAuthorizationRequest(id=auth.id,
                                                                         bytes=auth.bytes)
            req = InvokeWithLayerRequest(LAYER, self.client._init_request)
            await sender.send(req)
            self.auth_key = sender.auth_key
        return sender

    async def init_upload(self, file_id: int, file_size: int, part_size_kb: Optional[float] = None,
                          connection_count: Optional[int] = None) -> Tuple[int, int, bool]:
        connection_count = connection_count or self._get_connection_count(file_size)
        part_size = (part_size_kb or utils.get_appropriated_part_size(file_size)) * 1024
        part_count = (file_size + part_size - 1) // part_size
        is_large = file_size > 10 * 1024 * 1024
        await self._init_upload(connection_count, file_id, part_count, is_large)
        return part_size, part_count, is_large

    async def upload(self, part: bytes) -> None:
        await self.senders[self.upload_ticker].next(part)
        self.upload_ticker = (self.upload_ticker + 1) % len(self.senders)

    async def finish_upload(self) -> None:
        await self._cleanup()

    async def download(self, file: TypeLocation, file_size: int,
                       part_size_kb: Optional[float] = None,
                       connection_count: Optional[int] = None) -> AsyncGenerator[bytes, None]:
        connection_count = connection_count or self._get_connection_count(file_size)
        part_size = (part_size_kb or utils.get_appropriated_part_size(file_size)) * 1024
        part_count = math.ceil(file_size / part_size)
        log_telethon.debug("Starting parallel download: "
                           f"{connection_count} {part_size} {part_count} {file!s}")
        await self._init_download(connection_count, file, part_count, part_size)

        part = 0
        while part < part_count:
            tasks = []
            for sender in self.senders:
                tasks.append(self.loop.create_task(sender.next()))
            for task in tasks:
                data = await task
                if not data:
                    break
                yield data
                part += 1
                log_telethon.debug(f"Part {part} downloaded")

        log_telethon.debug("Parallel download finished, cleaning up connections")
        await self._cleanup()


parallel_transfer_locks: DefaultDict[int, asyncio.Lock] = defaultdict(lambda: asyncio.Lock())


def stream_file(file_to_stream: BinaryIO, chunk_size=131072):
    while True:
        data_read = file_to_stream.read(chunk_size)
        if not data_read:
            break
        yield data_read


async def _internal_transfer_to_telegram(client: TelegramClient,
                                         response: BinaryIO,
                                         progress_callback: callable,
                                         filename: str = "upload"
                                         ) -> Tuple[TypeInputFile, int]:
    file_id = helpers.generate_random_long()
    file_size = os.path.getsize(response.name)

    hash_md5 = hashlib.md5()
    uploader = ParallelTransferrer(client)
    part_size, part_count, is_large = await uploader.init_upload(file_id, file_size)
    buffer = bytearray()
    for data in stream_file(response):
        if progress_callback:
            r = progress_callback(response.tell(), file_size)
            if inspect.isawaitable(r):
                await r
        if not is_large:
            hash_md5.update(data)
        if len(buffer) == 0 and len(data) == part_size:
            await uploader.upload(data)
            continue
        new_len = len(buffer) + len(data)
        if new_len >= part_size:
            cutoff = part_size - len(buffer)
            buffer.extend(data[:cutoff])
            await uploader.upload(bytes(buffer))
            buffer.clear()
            buffer.extend(data[cutoff:])
        else:
            buffer.extend(data)
    if len(buffer) > 0:
        await uploader.upload(bytes(buffer))
    await uploader.finish_upload()
    if is_large:
        return InputFileBig(file_id, part_count, filename), file_size
    else:
        return InputFile(file_id, part_count, filename, hash_md5.hexdigest()), file_size


async def upload_file(client: TelegramClient,
                      file: BinaryIO,
                      progress_callback: callable = None,
                      filename: str = None
                      ) -> TypeInputFile:
    if filename is None:
        filename = getattr(file, "name", "upload")
    filename = os.path.basename(filename)
    res = (await _internal_transfer_to_telegram(client, file, progress_callback, filename))[0]
    return res


from telethon.errors import FloodWaitError

async def safe_send_file(client, chat_id, file_path, caption=None, force_document=False, progress_callback=None, thumb=None, attributes=None, supports_streaming=False, parse_mode="html"):
    """
    Safely sends a file to Telegram, using ParallelTransferrer for large files, and Telethon native send_file with retries for reliability.
    """
    file_size = os.path.getsize(file_path)
    uploaded_file = None
    
    # Only use parallel upload for files > 10MB to avoid connection overhead on small files
    if file_size > 10 * 1024 * 1024:
        for attempt in range(1, 4):
            try:
                with open(file_path, "rb") as f:
                    uploaded_file = await upload_file(client, f, progress_callback=progress_callback, filename=os.path.basename(file_path))
                break
            except FloodWaitError as e:
                print(f"FloodWait during parallel upload: sleeping {e.seconds}s")
                await asyncio.sleep(e.seconds + 1)
            except Exception as e:
                print(f"Parallel upload attempt {attempt}/3 failed: {e}")
                if attempt == 3:
                    # Fallback to direct path uploading if all parallel attempts fail
                    uploaded_file = file_path
                else:
                    await asyncio.sleep(5)
    else:
        uploaded_file = file_path

    # Send the file using native send_file with retries
    for attempt in range(1, 4):
        try:
            msg = await client.send_file(
                chat_id,
                uploaded_file,
                caption=caption,
                force_document=force_document,
                progress_callback=None,
                thumb=thumb,
                attributes=attributes,
                supports_streaming=supports_streaming,
                parse_mode=parse_mode
            )
            return msg
        except FloodWaitError as e:
            print(f"FloodWait during send_file: sleeping {e.seconds}s")
            await asyncio.sleep(e.seconds + 1)
        except Exception as e:
            print(f"Send file attempt {attempt}/3 failed: {e}")
            if attempt == 3:
                raise e
            await asyncio.sleep(5)


# CONFIG / SESSION FILE
CONFIG_FILE = "session.json"

# TELEGRAM API CREDENTIALS
API_ID = int(os.environ.get("API_ID")) if os.environ.get("API_ID") else None
API_HASH = os.environ.get("API_HASH")
BOT_TOKEN = os.environ.get("BOT_TOKEN")

# GLOBAL USER STATES FOR CHAT FLOWS
USER_STATES = {}
ACTIVE_MIRRORS = {}
ACTIVE_DOWNLOADS = []

client = TelegramClient('sanskriti_tg_bot_session', API_ID, API_HASH)

# --- Configuration Utilities ---
def load_config():
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r") as f:
                data = json.load(f)
            # Normalize keys to support active session.json format
            if "user_data" in data and isinstance(data["user_data"], dict):
                if "name" in data["user_data"] and not data.get("user_name"):
                    data["user_name"] = data["user_data"]["name"]
            
            defaults = {
                "mobile": "37904737549",
                "device_id": "5894tuj9tuj87",
                "jwt": "",
                "user_id": "",
                "user_name": "",
                "tg_owner_id": 1820180727,
                "allowed_users": []
            }
            for k, v in defaults.items():
                if k not in data:
                    data[k] = v
            return data
        except Exception:
            pass

    return {
        "mobile": "37904737549",
        "device_id": "5894tuj9tuj87",
        "jwt": "",
        "user_id": "",
        "user_name": "",
        "tg_owner_id": 1820180727,
        "allowed_users": []
    }

def save_config(config):
    with open(CONFIG_FILE, "w") as f:
        json.dump(config, f, indent=2)

def get_user_session(tg_user_id):
    config = load_config()
    sessions = config.get("user_sessions", {})
    user_str = str(tg_user_id)
    if user_str not in sessions:
        # Default session structure
        session = {
            "mobile": "",
            "device_id": "",
            "jwt": "",
            "user_id": "",
            "user_name": ""
        }
        # If this is the owner, copy from root config if present
        if tg_user_id == config.get("tg_owner_id"):
            session["mobile"] = config.get("mobile", "37904737549")
            session["device_id"] = config.get("device_id", "5894tuj9tuj87")
            session["jwt"] = config.get("jwt", "")
            session["user_id"] = config.get("user_id", "")
            session["user_name"] = config.get("user_name", "")
        sessions[user_str] = session
        config["user_sessions"] = sessions
        save_config(config)
    return sessions[user_str]

def save_user_session(tg_user_id, user_session):
    config = load_config()
    sessions = config.get("user_sessions", {})
    sessions[str(tg_user_id)] = user_session
    config["user_sessions"] = sessions
    # Also sync root if owner updates (for backwards compatibility)
    if tg_user_id == config.get("tg_owner_id"):
        config["mobile"] = user_session.get("mobile")
        config["device_id"] = user_session.get("device_id")
        config["jwt"] = user_session.get("jwt")
        config["user_id"] = user_session.get("user_id")
        config["user_name"] = user_session.get("user_name")
    save_config(config)

# --- Mirror / Telegram Upload Utilities ---
TEMP_DIR = "temp_downloads"
os.makedirs(TEMP_DIR, exist_ok=True)

# Global download serialization lock
DOWNLOAD_SEMAPHORE = asyncio.Semaphore(1)

# Cleanup any leftover files in temp_downloads on startup
try:
    for filename in os.listdir(TEMP_DIR):
        file_path = os.path.join(TEMP_DIR, filename)
        if os.path.isfile(file_path) or os.path.islink(file_path):
            os.unlink(file_path)
        elif os.path.isdir(file_path):
            import shutil
            shutil.rmtree(file_path)
except Exception as e:
    print(f"Startup storage purge failed: {e}")

def sanitize_filename(name):
    import re
    return re.sub(r'[^a-zA-Z0-9_\-\s]', '', name).strip()

def format_size(size_bytes):
    if size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.2f} KB"
    return f"{size_bytes / (1024 * 1024):.2f} MB"

def format_speed(speed_bytes_sec):
    if speed_bytes_sec < 1024 * 1024:
        return f"{speed_bytes_sec / 1024:.2f} KB/s"
    return f"{speed_bytes_sec / (1024 * 1024):.2f} MB/s"

def format_eta(seconds):
    if seconds is None or seconds < 0:
        return "Unknown"
    minutes = int(seconds // 60)
    secs = int(seconds % 60)
    return f"{minutes:02d}:{secs:02d}"

async def call_api_async(client_api, endpoint, payload):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, lambda: client_api.call_api(endpoint, payload))

async def get_m3u8_total_duration(url):
    try:
        import aiohttp
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers={"Referer": "https://player.akamai.net.in/"}, timeout=10) as r:
                if r.status == 200:
                    text = await r.text()
                    durations = re.findall(r'#EXTINF:([0-9.]+)', text)
                    total_sec = sum(float(d) for d in durations)
                    return total_sec
    except Exception:
        pass
    return None

async def get_video_info(video_path):
    try:
        cmd = [
            'ffprobe', '-v', 'error',
            '-show_entries', 'stream=width,height,duration:format=duration',
            '-of', 'json',
            video_path
        ]
        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )
        stdout, _ = await process.communicate()
        data = json.loads(stdout.decode('utf-8'))
        
        streams = data.get('streams', [])
        width = 1280
        height = 720
        duration = 0.0
        
        if streams:
            stream = streams[0]
            width = int(stream.get('width', 1280))
            height = int(stream.get('height', 720))
            duration_str = stream.get('duration')
            if duration_str:
                duration = float(duration_str)
                
        if duration == 0.0:
            format_data = data.get('format', {})
            duration_str = format_data.get('duration')
            if duration_str:
                duration = float(duration_str)
                
        return width, height, duration
    except Exception:
        return 1280, 720, 0.0

async def extract_thumbnail(video_path, thumb_path, duration):
    try:
        seek_sec = "00:00:02"
        if duration > 0 and duration < 2:
            seek_sec = f"00:00:00.{int(duration * 500):03d}"
            
        cmd = [
            'ffmpeg', '-y',
            '-ss', seek_sec,
            '-i', video_path,
            '-vframes', '1',
            thumb_path
        ]
        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL
        )
        await process.wait()
        return os.path.exists(thumb_path)
    except Exception:
        return False

async def mirror_pdf(url, title, event, course_id=None, pdf_id=None, subject_id=None, chapter_id=None, progress_msg=None, msg_prefix="", index=None):
    sender_id = event.sender_id
    buttons = [[Button.inline("❌ Cancel Mirroring", f"cancel_mirror_{sender_id}".encode())]]
    
    if sender_id not in ACTIVE_MIRRORS:
        ACTIVE_MIRRORS[sender_id] = {"cancelled": False, "process": None}
        
    if ACTIVE_MIRRORS[sender_id]["cancelled"]:
        return False
        
    title_prefix = f"{index}. " if index else ""
    display_title = f"{title_prefix}{title}"
        
    if progress_msg is None:
        progress_msg = await event.respond(f"{msg_prefix}⏳ **Initializing PDF Download:** {display_title}...", buttons=buttons)
    else:
        try: await progress_msg.edit(f"{msg_prefix}⏳ **Initializing PDF Download:** {display_title}...", buttons=buttons)
        except: pass
    
    if ACTIVE_DOWNLOADS:
        try:
            current_active = ACTIVE_DOWNLOADS[0]
            await progress_msg.edit(f"{msg_prefix}⏳ **Waiting in queue...** (Only one download runs at a time)\nFile: {display_title}\n\n**Currently active download:** `{current_active}`", buttons=buttons)
        except: pass
        
    safe_title = sanitize_filename(display_title)
    file_path = os.path.join(TEMP_DIR, f"{safe_title}.pdf")
    
    try:
        if ACTIVE_DOWNLOADS:
            try:
                current_active = ACTIVE_DOWNLOADS[0]
                await progress_msg.edit(f"{msg_prefix}⏳ **Waiting in queue...** (Only one download runs at a time)\nFile: {display_title}\n\n**Currently active download:** `{current_active}`", buttons=buttons)
            except: pass

        async with DOWNLOAD_SEMAPHORE:
            ACTIVE_DOWNLOADS.append(display_title)
            if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                raise Exception("CANCELLED")
                
            try: await progress_msg.edit(f"{msg_prefix}⏳ **Downloading PDF:** {display_title}...", buttons=buttons)
            except: pass
            
            import aiohttp
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=45) as r:
                    r.raise_for_status()
                    total_bytes = int(r.headers.get('content-length', 0))
                    
                    downloaded_bytes = 0
                    start_time = time.time()
                    last_update = 0
                    
                    with open(file_path, 'wb') as f:
                        async for chunk in r.content.iter_chunked(65536):
                            if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                                raise Exception("CANCELLED")
                            if chunk:
                                f.write(chunk)
                                downloaded_bytes += len(chunk)
                                
                                now = time.time()
                                if total_bytes > 0 and (now - last_update >= 2.0 or downloaded_bytes == total_bytes):
                                    last_update = now
                                    elapsed = now - start_time
                                    speed = downloaded_bytes / elapsed if elapsed > 0 else 0
                                    progress = downloaded_bytes / total_bytes
                                    filled = int(progress * 20)
                                    bar = "█" * filled + "░" * (20 - filled)
                                    
                                    remaining = total_bytes - downloaded_bytes
                                    eta = remaining / speed if speed > 0 else 0
                                    
                                    text = (
                                        f"{msg_prefix}"
                                        f"📥 Downloading file...\n\n"
                                        f"🌀 प्रगति (Progress): [{bar}] {progress * 100:.1f}%\n"
                                        f"💾 साइज: {format_size(downloaded_bytes)} / {format_size(total_bytes)}\n"
                                        f"⚡ गति (Speed): {format_speed(speed)}\n"
                                        f"⏳ अनुमानित समय (ETA): {format_eta(eta)}\n"
                                        f"📂 बाकी साइज (Remaining): {format_size(remaining)}"
                                    )
                                    try:
                                        await progress_msg.edit(text, buttons=buttons)
                                    except:
                                        pass
            
            if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                raise Exception("CANCELLED")
                
            try: await progress_msg.edit(f"{msg_prefix}📤 **Uploading PDF to Telegram:** {display_title}...", buttons=buttons)
            except: pass
            
            upload_start = time.time()
            last_upload_update = 0
            
            async def upload_progress(sent_bytes, total_bytes):
                nonlocal last_upload_update
                if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                    raise Exception("CANCELLED")
                now = time.time()
                if now - last_upload_update >= 2.0 or sent_bytes == total_bytes:
                     last_upload_update = now
                     elapsed = now - upload_start
                     speed = sent_bytes / elapsed if elapsed > 0 else 0
                     progress = sent_bytes / total_bytes
                     filled = int(progress * 20)
                     bar = "█" * filled + "░" * (20 - filled)
                     
                     remaining = total_bytes - sent_bytes
                     eta = remaining / speed if speed > 0 else 0
                     
                     text = (
                          f"{msg_prefix}"
                          f"📤 Uploading file...\n\n"
                          f"🌀 प्रगति (Progress): [{bar}] {progress * 100:.1f}%\n"
                          f"💾 साइज: {format_size(sent_bytes)} / {format_size(total_bytes)}\n"
                          f"⚡ गति (Speed): {format_speed(speed)}\n"
                          f"⏳ अनुमानित समय (ETA): {format_eta(eta)}\n"
                          f"📂 बाकी साइज (Remaining): {format_size(remaining)}"
                     )
                     try:
                         await progress_msg.edit(text, buttons=buttons)
                     except:
                         pass

            batch_name = "Sanskriti Course"
            subject_name = "General"
            chapter_name = "General"
            if course_id:
                try:
                    batch_name, subject_name, chapter_name = await get_course_subject_chapter_titles(course_id, "pdf", subject_id, chapter_id, event.sender_id)
                except Exception as e:
                    print(f"Error resolving titles for PDF: {e}")
                    
            import datetime
            current_date = datetime.datetime.now().strftime('%Y-%m-%d')
            
            import html
            escaped_title = html.escape(display_title)
            escaped_subject = html.escape(subject_name)
            escaped_chapter = html.escape(chapter_name)
            escaped_batch = html.escape(batch_name)
            display_pdf_id = str(index) if index is not None else str(pdf_id or 'N/A')
            escaped_pdf_id = html.escape(display_pdf_id)
            escaped_date = html.escape(current_date)
            
            pdf_caption = (
                f"📄 PDF ID: {escaped_pdf_id}\n"
                f"📝 {escaped_title}\n"
                f"<blockquote>📚 Subject: {escaped_subject}\n"
                f"Chapter: {escaped_chapter}</blockquote>\n"
                f"📅 Date: {escaped_date}\n"
                f"<blockquote>🎓 Batch/Course: {escaped_batch}</blockquote>"
            )

            await safe_send_file(
                client,
                get_upload_chat(event), 
                file_path, 
                caption=pdf_caption,
                force_document=True,
                progress_callback=upload_progress
            )
            try: await progress_msg.edit(f"✅ **PDF Uploaded successfully:** {display_title}")
            except: pass
            return True
    except Exception as e:
        if str(e) == "CANCELLED":
            try: await progress_msg.edit(f"❌ **Mirroring Cancelled by user:** {display_title}")
            except: pass
        else:
            try: await progress_msg.edit(f"❌ **Failed to upload PDF:** {display_title}\nError: `{str(e)}`")
            except: pass
        return False
    finally:
        if display_title in ACTIVE_DOWNLOADS:
            ACTIVE_DOWNLOADS.remove(display_title)
        if os.path.exists(file_path):
            try: os.remove(file_path)
            except: pass

async def get_lecture_m3u8_url(course_id, lecture_id, timestamp, tg_user_id, chapter_id=None):
    user_sess = get_user_session(tg_user_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    token = f"{lecture_id}_0_{timestamp}"
    
    payload = {
        "name": token,
        "course_id": course_id,
        "tile_id": "0",
        "type": "video",
        "device_id": user_sess["device_id"],
        "device_type": "1",
        "mobile": user_sess["mobile"]
    }
    
    response = await call_api_async(client_api, "video_file_uploader/get_dist_links", payload)
    if not response.get("status"):
        # Fallback: if not purchased, try to extract dfile_url from the lectures list
        if chapter_id:
            lec_payload = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "3",
                "topic_id": chapter_id
            }
            res_lec = await call_api_async(client_api, "courses/exam/get_video_data", lec_payload)
            dfile_url = None
            if res_lec.get("status"):
                lec_list = res_lec.get("data", {}).get("list", [])
                for lec in lec_list:
                    if str(lec.get("id")) == str(lecture_id):
                        dfile_url = lec.get("dfile_url")
                        break
            if dfile_url:
                fixed = fix_live_m3u8_url(dfile_url, "480")
                return fixed, None
        return None, f"API failed: {response.get('message')}"
        
    data = response.get("data", {})
    meta = data.get("meta", "")
    if not meta:
        return fix_live_m3u8_url(data.get("link")), None
        
    decrypted = decrypt_meta_link(meta, token)
    if "error" in decrypted:
        return None, f"Decryption error: {decrypted['error']}"
        
    links = decrypted.get("link", [])
    if not links:
        return None, "No links in decrypted response."
        
    def get_resolution(link):
        try: return int(link.get("title", 0))
        except: return 0
        
    sorted_links = sorted(links, key=get_resolution, reverse=True)
    best_url = sorted_links[0].get("url")
    fixed_best = fix_live_m3u8_url(best_url, sorted_links[0].get("title"))
    return fixed_best, None

async def mirror_video(course_id, lecture_id, timestamp, title, event, chapter_id=None, subject_id=None, progress_msg=None, msg_prefix="", index=None):
    sender_id = event.sender_id
    buttons = [[Button.inline("❌ Cancel Mirroring", f"cancel_mirror_{sender_id}".encode())]]
    
    if sender_id not in ACTIVE_MIRRORS:
        ACTIVE_MIRRORS[sender_id] = {"cancelled": False, "process": None}
        
    if ACTIVE_MIRRORS[sender_id]["cancelled"]:
        return False
        
    title_prefix = f"{index}. " if index else ""
    display_title = f"{title_prefix}{title}"
        
    if progress_msg is None:
        progress_msg = await event.respond(f"{msg_prefix}⏳ **Resolving stream for:** {display_title}...", buttons=buttons)
    else:
        try: await progress_msg.edit(f"{msg_prefix}⏳ **Resolving stream for:** {display_title}...", buttons=buttons)
        except: pass
    
    if ACTIVE_DOWNLOADS:
        try:
            current_active = ACTIVE_DOWNLOADS[0]
            await progress_msg.edit(f"{msg_prefix}⏳ **Waiting in queue...** (Only one download runs at a time)\nFile: {display_title}\n\n**Currently active download:** `{current_active}`", buttons=buttons)
        except: pass
        
    m3u8_url, err = await get_lecture_m3u8_url(course_id, lecture_id, timestamp, event.sender_id, chapter_id=chapter_id)
    if err or not m3u8_url:
        try: await progress_msg.edit(f"{msg_prefix}❌ **Failed to resolve stream:** {display_title}\nError: `{err or 'Unknown'}`", buttons=buttons)
        except: pass
        return False
        
    safe_title = sanitize_filename(display_title)
    file_path = os.path.join(TEMP_DIR, f"{safe_title}.mp4")
    thumb_path = os.path.join(TEMP_DIR, f"{safe_title}_thumb.jpg")
    
    try:
        if ACTIVE_DOWNLOADS:
            try:
                current_active = ACTIVE_DOWNLOADS[0]
                await progress_msg.edit(f"{msg_prefix}⏳ **Waiting in queue...** (Only one download runs at a time)\nFile: {display_title}\n\n**Currently active download:** `{current_active}`", buttons=buttons)
            except: pass

        async with DOWNLOAD_SEMAPHORE:
            ACTIVE_DOWNLOADS.append(display_title)
            if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                raise Exception("CANCELLED")
                
            # Proactively clear temp_downloads before starting the download to ensure storage is clean
            try:
                for filename in os.listdir(TEMP_DIR):
                    file_path_temp = os.path.join(TEMP_DIR, filename)
                    if os.path.isfile(file_path_temp) or os.path.islink(file_path_temp):
                        try: os.unlink(file_path_temp)
                        except: pass
            except Exception as e:
                print(f"Pre-download storage purge failed: {e}")
                
            # Get total duration of the playlist for progress calculation
            total_duration = await get_m3u8_total_duration(m3u8_url)
            
            max_retries = 3
            download_success = False
            for attempt in range(1, max_retries + 1):
                if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                    raise Exception("CANCELLED")
                
                try:
                    if os.path.exists(file_path):
                        os.remove(file_path)
                except:
                    pass
                
                yt_dlp_success = False
                import shutil
                if shutil.which("yt-dlp"):
                    try:
                        try: await progress_msg.edit(f"{msg_prefix}📥 **Downloading (yt-dlp attempt {attempt}/{max_retries}):** {display_title}...", buttons=buttons)
                        except: pass
                        
                        cmd = [
                            'yt-dlp',
                            '--referer', 'https://player.akamai.net.in/',
                            '--concurrent-fragments', '50',
                            '--no-cache-dir',
                            '--fragment-retries', '20',
                            '--retries', '20',
                            '--newline',
                            '-o', file_path,
                            m3u8_url
                        ]
                        
                        process = await asyncio.create_subprocess_exec(
                            *cmd,
                            stdout=asyncio.subprocess.PIPE,
                            stderr=asyncio.subprocess.PIPE
                        )
                        ACTIVE_MIRRORS[sender_id]["process"] = process
                        
                        start_time = time.time()
                        last_update = 0
                        
                        while True:
                            if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                                try:
                                    process.terminate()
                                except:
                                    pass
                                raise Exception("CANCELLED")
                                
                            line_bytes = await process.stdout.readline()
                            if not line_bytes:
                                break
                            line = line_bytes.decode('utf-8', errors='ignore').strip()
                            
                            # Parse progress
                            if line.startswith('[download]'):
                                percent_match = re.search(r'(\d+(?:\.\d+)?)%', line)
                                if percent_match:
                                    percent = float(percent_match.group(1))
                                    
                                    now = time.time()
                                    if now - last_update >= 2.0 or percent == 100.0:
                                        last_update = now
                                        filled = int(percent / 5)
                                        bar = "█" * filled + "░" * (20 - filled)
                                        
                                        # Try to extract other info
                                        size_match = re.search(r'of\s+(?:~\s*)?(\d+(?:\.\d+)?\w+)', line)
                                        speed_match = re.search(r'at\s+(\d+(?:\.\d+)?\w+/s)', line)
                                        eta_match = re.search(r'ETA\s+(\d+:\d+)', line)
                                        
                                        size_str = size_match.group(1) if size_match else "Unknown"
                                        speed_str = speed_match.group(1) if speed_match else "Unknown"
                                        eta_str = eta_match.group(1) if eta_match else "Unknown"
                                        
                                        text = (
                                            f"{msg_prefix}"
                                            f"📥 Downloading file (yt-dlp attempt {attempt}/{max_retries})...\n\n"
                                            f"🌀 प्रगति (Progress): [{bar}] {percent:.1f}%\n"
                                            f"💾 साइज: {size_str}\n"
                                            f"⚡ गति (Speed): {speed_str}\n"
                                            f"⏳ अनुमानित समय (ETA): {eta_str}"
                                        )
                                        try:
                                            await progress_msg.edit(text, buttons=buttons)
                                        except:
                                            pass
                        
                        stdout_data, stderr_data = await process.communicate()
                        ACTIVE_MIRRORS[sender_id]["process"] = None
                        
                        if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                            raise Exception("CANCELLED")
                            
                        if process.returncode == 0:
                            yt_dlp_success = True
                        else:
                            err_msg = stderr_data.decode('utf-8', errors='ignore')[-200:]
                            print(f"yt-dlp failed, falling back to ffmpeg: {err_msg}")
                    except Exception as e:
                        if str(e) == "CANCELLED":
                            raise Exception("CANCELLED")
                        print(f"yt-dlp error, falling back to ffmpeg: {e}")
                        
                if not yt_dlp_success:
                    cmd = [
                        'ffmpeg', '-y',
                        '-http_persistent', '1',
                        '-headers', 'Referer: https://player.akamai.net.in/\r\n',
                        '-reconnect', '1',
                        '-reconnect_streamed', '1',
                        '-reconnect_delay_max', '5',
                        '-i', m3u8_url,
                        '-c', 'copy',
                        '-bsf:a', 'aac_adtstoasc',
                        '-progress', '-',
                        file_path
                    ]
                    
                    process = await asyncio.create_subprocess_exec(
                        *cmd,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE
                    )
                    ACTIVE_MIRRORS[sender_id]["process"] = process
                    
                    async def read_stderr(stream):
                        err_data = []
                        while True:
                            line = await stream.readline()
                            if not line:
                                break
                            err_data.append(line)
                        return b"".join(err_data)
                        
                    stderr_task = asyncio.create_task(read_stderr(process.stderr))
                    
                    start_time = time.time()
                    last_update = 0
                    downloaded_bytes = 0
                    current_duration = 0.0
                    
                    while True:
                        if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                            try:
                                process.terminate()
                            except:
                                pass
                            raise Exception("CANCELLED")
                            
                        line_bytes = await process.stdout.readline()
                        if not line_bytes:
                            break
                        line = line_bytes.decode('utf-8', errors='ignore').strip()
                        
                        if '=' in line:
                            parts_ff = line.split('=', 1)
                            if len(parts_ff) == 2:
                                key, val = parts_ff[0].strip(), parts_ff[1].strip()
                                if key == 'total_size':
                                    try:
                                        downloaded_bytes = int(val)
                                    except:
                                        downloaded_bytes = 0
                                elif key == 'out_time_us':
                                    try:
                                        current_us = int(val)
                                        current_duration = current_us / 1000000.0
                                    except:
                                        current_duration = 0.0
                                        
                        now = time.time()
                        if now - last_update >= 2.0 or line.startswith('progress=end'):
                            last_update = now
                            elapsed = now - start_time
                            speed = downloaded_bytes / elapsed if elapsed > 0 else 0
                            
                            if total_duration and total_duration > 0:
                                progress = current_duration / total_duration
                                if progress > 1.0:
                                    progress = 1.0
                                total_bytes = downloaded_bytes / progress if progress > 0.001 else 0
                            else:
                                progress = 0
                                total_bytes = 0
                                
                            filled = int(progress * 20)
                            bar = "█" * filled + "░" * (20 - filled)
                            remaining = max(0, total_bytes - downloaded_bytes) if total_bytes > 0 else 0
                            eta = remaining / speed if speed > 0 else 0
                            
                            size_str = f"{format_size(downloaded_bytes)} / {format_size(total_bytes)}" if total_bytes > 0 else f"{format_size(downloaded_bytes)} / Unknown"
                            remaining_str = format_size(remaining) if total_bytes > 0 else "Unknown"
                            eta_str = format_eta(eta) if total_bytes > 0 else "Unknown"
                            
                            text = (
                                f"{msg_prefix}"
                                f"📥 Downloading file (ffmpeg attempt {attempt}/{max_retries})...\n\n"
                                f"🌀 प्रगति (Progress): [{bar}] {progress * 100:.1f}%\n"
                                f"💾 साइज: {size_str}\n"
                                f"⚡ गति (Speed): {format_speed(speed)}\n"
                                f"⏳ अनुमानित समय (ETA): {eta_str}\n"
                                f"📂 बाकी साइज (Remaining): {remaining_str}"
                            )
                            try:
                                await progress_msg.edit(text, buttons=buttons)
                            except:
                                pass
                                
                    await process.wait()
                    stderr_output = await stderr_task
                    ACTIVE_MIRRORS[sender_id]["process"] = None
                    
                    if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                        raise Exception("CANCELLED")
                        
                    if process.returncode != 0:
                        err_msg = stderr_output.decode('utf-8', errors='ignore')[-300:]
                        print(f"ffmpeg download attempt {attempt} failed: {err_msg}")
                
                # Check validation of downloaded file
                if os.path.exists(file_path) and os.path.getsize(file_path) > 0:
                    width, height, duration = await get_video_info(file_path)
                    if total_duration and total_duration > 0 and duration > 0:
                        if duration >= (total_duration * 0.90):
                            download_success = True
                            break
                        else:
                            print(f"Warning: Downloaded duration ({duration:.1f}s) is less than expected ({total_duration:.1f}s). Retrying...")
                    else:
                        # Fallback if duration extraction fails
                        download_success = True
                        break
                
                await asyncio.sleep(2)
                
            if not download_success:
                raise Exception("Failed to download a complete video file after 3 attempts.")
                
            try: await progress_msg.edit(f"{msg_prefix}📤 **Extracting video thumbnail and metadata...**", buttons=buttons)
            except: pass
            
            width, height, duration = await get_video_info(file_path)
            if duration == 0.0 and total_duration:
                duration = total_duration
                
            has_thumb = await extract_thumbnail(file_path, thumb_path, duration)
    
            try: await progress_msg.edit(f"{msg_prefix}📤 **Uploading video to Telegram:** {display_title}...", buttons=buttons)
            except: pass
            
            upload_start = time.time()
            last_upload_update = 0
            
            async def upload_progress(sent_bytes, total_bytes):
                nonlocal last_upload_update
                if ACTIVE_MIRRORS[sender_id]["cancelled"]:
                    raise Exception("CANCELLED")
                now = time.time()
                if now - last_upload_update >= 2.0 or sent_bytes == total_bytes:
                    last_upload_update = now
                    elapsed = now - upload_start
                    speed = sent_bytes / elapsed if elapsed > 0 else 0
                    progress = sent_bytes / total_bytes
                    filled = int(progress * 20)
                    bar = "█" * filled + "░" * (20 - filled)
                    
                    remaining = total_bytes - sent_bytes
                    eta = remaining / speed if speed > 0 else 0
                    
                    text = (
                        f"{msg_prefix}"
                        f"📤 Uploading file...\n\n"
                        f"🌀 प्रगति (Progress): [{bar}] {progress * 100:.1f}%\n"
                        f"💾 साइज: {format_size(sent_bytes)} / {format_size(total_bytes)}\n"
                        f"⚡ गति (Speed): {format_speed(speed)}\n"
                        f"⏳ अनुमानित समय (ETA): {format_eta(eta)}\n"
                        f"📂 बाकी साइज (Remaining): {format_size(remaining)}"
                    )
                    try:
                        await progress_msg.edit(text, buttons=buttons)
                    except:
                        pass
                        
            video_attrs = [
                DocumentAttributeVideo(
                    duration=int(duration),
                    w=width,
                    h=height,
                    supports_streaming=True
                )
            ]
    
            batch_name = "Sanskriti Course"
            subject_name = "General"
            chapter_name = "General"
            if course_id:
                try:
                    batch_name, subject_name, chapter_name = await get_course_subject_chapter_titles(course_id, "video", subject_id, chapter_id, event.sender_id)
                except Exception as e:
                    print(f"Error resolving titles for video: {e}")
            
            import datetime
            current_date = datetime.datetime.now().strftime('%Y-%m-%d')
            
            import html
            escaped_title = html.escape(display_title)
            escaped_subject = html.escape(subject_name)
            escaped_chapter = html.escape(chapter_name)
            escaped_batch = html.escape(batch_name)
            display_lec_id = str(index) if index is not None else str(lecture_id or 'N/A')
            escaped_lec_id = html.escape(display_lec_id)
            escaped_date = html.escape(current_date)
            
            video_caption = (
                f"🎥 Video ID: {escaped_lec_id}\n"
                f"📝 {escaped_title} [{width}x{height}p]\n"
                f"<blockquote>📚 Subject: {escaped_subject}\n"
                f"Chapter: {escaped_chapter}</blockquote>\n"
                f"📅 Date: {escaped_date}\n"
                f"<blockquote>🎓 Batch/Course: {escaped_batch}</blockquote>"
            )
 
            await safe_send_file(
                client,
                get_upload_chat(event),
                file_path,
                caption=video_caption,
                thumb=thumb_path if has_thumb else None,
                attributes=video_attrs,
                supports_streaming=True,
                progress_callback=upload_progress
            )
            try: await progress_msg.edit(f"✅ **Video Uploaded successfully:** {display_title}")
            except: pass
            return True
    except Exception as e:
        if str(e) == "CANCELLED":
            try: await progress_msg.edit(f"❌ **Mirroring Cancelled by user:** {display_title}")
            except: pass
        else:
            try: await progress_msg.edit(f"❌ **Failed to upload video:** {display_title}\nError: `{str(e)}`")
            except: pass
        return False
    finally:
        if display_title in ACTIVE_DOWNLOADS:
            ACTIVE_DOWNLOADS.remove(display_title)
        if os.path.exists(file_path):
            try: os.remove(file_path)
            except: pass
        if os.path.exists(thumb_path):
            try: os.remove(thumb_path)
            except: pass

async def mirror_chapter(course_id, tile_type, subject_id, chapter_id, chapter_title, event, range_input="all", action_type="mirror", status_msg=None):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    sender_id = event.sender_id
    buttons = [[Button.inline("❌ Cancel Mirroring", f"cancel_mirror_{sender_id}".encode())]]
    
    should_delete_status = False
    if status_msg is None:
        status_msg = await event.respond(f"⏳ **Preparing to mirror chapter:** {chapter_title}...", buttons=buttons)
        should_delete_status = True
    else:
        try: await status_msg.edit(f"⏳ **Preparing to mirror chapter:** {chapter_title}...", buttons=buttons)
        except: pass
        
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": user_sess["user_id"],
        "id": course_id,
        "layer": "3",
        "topic_id": chapter_id
    }
    
    response = await call_api_async(client_api, endpoint, payload)
    if not response.get("status"):
        await status_msg.edit(f"❌ **Failed to load lectures for chapter:** {chapter_title}")
        return
        
    lec_list = response.get("data", {}).get("list", [])
    if not lec_list:
        await status_msg.edit(f"ℹ️ **No lectures found in chapter:** {chapter_title}")
        return
        
    total = len(lec_list)
    indices = parse_range_input(range_input, total)
    filtered_list = [lec_list[i - 1] for i in indices]
    total_filtered = len(filtered_list)
    
    if action_type == "txt":
        if should_delete_status:
            try: await status_msg.delete()
            except: pass
        await generate_and_send_txt(filtered_list, course_id, tile_type, event, chapter_title, chapter_id=chapter_id)
        return
        
    await status_msg.edit(f"🚀 Found **{total_filtered}** items (filtered from {total}) in chapter **{chapter_title}**.\nStarting mirroring...", buttons=buttons)
    
    success_count = 0
    for idx, lec in enumerate(filtered_list, 1):
        if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            break
        title = lec.get("title", "Unknown")
        msg_prefix = f"📂 **Chapter:** {chapter_title}\n🔄 **[Item {idx}/{total_filtered}]:** `{title}`\n\n"
        success = False
        if tile_type == "video":
            token = lec.get("token")
            if token and "_" in token:
                parts = token.split("_")
                lec_id = parts[0]
                timestamp = parts[2]
                success = await mirror_video(course_id, lec_id, timestamp, title, event, chapter_id=chapter_id, subject_id=subject_id, progress_msg=status_msg, msg_prefix=msg_prefix, index=indices[idx-1])
        else:
            file_url = lec.get("file_url")
            pdf_id = lec.get("id")
            if file_url:
                success = await mirror_pdf(file_url, title, event, course_id=course_id, pdf_id=pdf_id, subject_id=subject_id, chapter_id=chapter_id, progress_msg=status_msg, msg_prefix=msg_prefix, index=indices[idx-1])
                
        if success:
            success_count += 1
        else:
            if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
                break
            try: await status_msg.edit(f"⚠️ **Failed to upload item {idx}/{total_filtered}:** {title}", buttons=buttons)
            except: pass
            await asyncio.sleep(3)
            
    if should_delete_status:
        if not ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            try: await status_msg.edit(f"🏆 **Mirroring Complete for Chapter {chapter_title}!**\nSuccessfully uploaded **{success_count} / {total_filtered}** items.", buttons=None)
            except: pass
        else:
            try: await status_msg.delete()
            except: pass

async def mirror_subject(course_id, tile_type, subject_id, subject_title, event, range_input="all", action_type="mirror", status_msg=None):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    sender_id = event.sender_id
    buttons = [[Button.inline("❌ Cancel Mirroring", f"cancel_mirror_{sender_id}".encode())]]
    
    should_delete_status = False
    if status_msg is None:
        status_msg = await event.respond(f"⏳ **Preparing to mirror subject:** {subject_title}...", buttons=buttons)
        should_delete_status = True
    else:
        try: await status_msg.edit(f"⏳ **Preparing to mirror subject:** {subject_title}...", buttons=buttons)
        except: pass
        
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": user_sess["user_id"],
        "id": course_id,
        "layer": "2",
        "subject_id": subject_id
    }
    
    response = await call_api_async(client_api, endpoint, payload)
    if not response.get("status"):
        await status_msg.edit(f"❌ **Failed to load chapters for subject:** {subject_title}")
        return
        
    chap_list = response.get("data", {}).get("list", [])
    if not chap_list:
        await status_msg.edit(f"ℹ️ **No chapters found in subject:** {subject_title}")
        return
        
    total_chaps = len(chap_list)
    indices = parse_range_input(range_input, total_chaps)
    filtered_chaps = [chap_list[i - 1] for i in indices]
    total_filtered = len(filtered_chaps)
    
    if action_type == "txt":
        all_lectures = []
        for idx, chap in enumerate(filtered_chaps, 1):
            chap_id = chap.get("id")
            chap_title = chap.get("title", "Unknown")
            
            payload_lec = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "3",
                "topic_id": chap_id
            }
            res_lec = await call_api_async(client_api, endpoint, payload_lec)
            if res_lec.get("status"):
                lecs = res_lec.get("data", {}).get("list", [])
                for l in lecs:
                    l["title"] = f"[{chap_title}] {l.get('title', 'Unknown')}"
                    all_lectures.append(l)
        if should_delete_status:
            try: await status_msg.delete()
            except: pass
        await generate_and_send_txt(all_lectures, course_id, tile_type, event, subject_title)
        return
        
    await status_msg.edit(f"🚀 Found **{total_filtered}** chapters (filtered from {total_chaps}) in subject **{subject_title}**.\nMirroring each chapter sequentially...", buttons=buttons)
    
    for idx, chap in enumerate(filtered_chaps, 1):
        if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            break
        chap_title = chap.get("title", "Unknown")
        chap_id = chap.get("id")
        await mirror_chapter(course_id, tile_type, subject_id, chap_id, chap_title, event, range_input="all", action_type="mirror", status_msg=status_msg)
        if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            break
        
    if should_delete_status:
        if not ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            try: await status_msg.edit(f"🏆 **Mirroring Complete for Subject {subject_title}!**", buttons=None)
            except: pass
        else:
            try: await status_msg.delete()
            except: pass

async def mirror_course(course_id, course_title, event, action_type="mirror", status_msg=None):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    sender_id = event.sender_id
    buttons = [[Button.inline("❌ Cancel Mirroring", f"cancel_mirror_{sender_id}".encode())]]
    
    should_delete_status = False
    if status_msg is None:
        status_msg = await event.respond(f"⏳ **Preparing to mirror course:** {course_title}...", buttons=buttons)
        should_delete_status = True
    else:
        try: await status_msg.edit(f"⏳ **Preparing to mirror course:** {course_title}...", buttons=buttons)
        except: pass
        
    payload = {"user_id": user_sess["user_id"], "id": course_id}
    response = await call_api_async(client_api, "courses/exam/get_basic_data", payload)
    
    if not response.get("status"):
        await status_msg.edit(f"❌ **Failed to load course basic data:** {course_title}")
        return
        
    tiles = response.get("data", {}).get("tiles", [])
    tile_types = [tile.get("type") for tile in tiles if tile.get("type") in ["video", "pdf"]]
            
    if not tile_types:
        await status_msg.edit(f"ℹ️ **No media sections found for course:** {course_title}")
        return
        
    if action_type == "txt":
        for t_type in tile_types:
            endpoint = "courses/exam/get_video_data" if t_type == "video" else "courses/exam/get_pdf_data"
            sub_payload = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "1",
                "tileId": "0"
            }
            sub_response = await call_api_async(client_api, endpoint, sub_payload)
            if sub_response.get("status"):
                sub_list = sub_response.get("data", {}).get("list", [])
                type_items = []
                for sub in sub_list:
                    sub_id = sub.get("id")
                    sub_title = sub.get("title", "Subject")
                    
                    chap_payload = {
                        "user_id": user_sess["user_id"],
                        "id": course_id,
                        "layer": "2",
                        "subject_id": sub_id
                    }
                    chap_res = await call_api_async(client_api, endpoint, chap_payload)
                    if chap_res.get("status"):
                        chap_list = chap_res.get("data", {}).get("list", [])
                        for chap in chap_list:
                            chap_id = chap.get("id")
                            chap_title = chap.get("title", "Chapter")
                            
                            lec_payload = {
                                "user_id": user_sess["user_id"],
                                "id": course_id,
                                "layer": "3",
                                "topic_id": chap_id
                            }
                            lec_res = await call_api_async(client_api, endpoint, lec_payload)
                            if lec_res.get("status"):
                                lecs = lec_res.get("data", {}).get("list", [])
                                for l in lecs:
                                    l["title"] = f"[{sub_title} - {chap_title}] {l.get('title', 'Unknown')}"
                                    type_items.append(l)
                if type_items:
                    await generate_and_send_txt(type_items, course_id, t_type, event, f"{course_title} - {t_type.upper()}")
        if should_delete_status:
            try: await status_msg.delete()
            except: pass
        return
        
    await status_msg.edit(f"🚀 Starting course mirroring for **{course_title}** (Sections: {', '.join(tile_types)})...", buttons=buttons)
    
    for t_type in tile_types:
        if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            break
        endpoint = "courses/exam/get_video_data" if t_type == "video" else "courses/exam/get_pdf_data"
        sub_payload = {
            "user_id": user_sess["user_id"],
            "id": course_id,
            "layer": "1",
            "tileId": "0"
        }
        sub_response = await call_api_async(client_api, endpoint, sub_payload)
        
        if sub_response.get("status"):
            sub_list = sub_response.get("data", {}).get("list", [])
            for sub in sub_list:
                if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
                    break
                sub_title = sub.get("title", "Unknown")
                sub_id = sub.get("id")
                await mirror_subject(course_id, t_type, sub_id, sub_title, event, range_input="all", action_type="mirror", status_msg=status_msg)
                if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
                    break
                
    if should_delete_status:
        if not ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            try: await status_msg.edit(f"🏆 **Entire Course Mirroring Complete for:** {course_title}! 🎉", buttons=None)
            except: pass
        else:
            try: await status_msg.delete()
            except: pass

async def mirror_tile_type(course_id, tile_type, event, range_input="all", action_type="mirror", status_msg=None):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    sender_id = event.sender_id
    buttons = [[Button.inline("❌ Cancel Mirroring", f"cancel_mirror_{sender_id}".encode())]]
    
    should_delete_status = False
    if status_msg is None:
        status_msg = await event.respond(f"⏳ **Preparing to mirror all {tile_type.upper()} subjects...**", buttons=buttons)
        should_delete_status = True
    else:
        try: await status_msg.edit(f"⏳ **Preparing to mirror all {tile_type.upper()} subjects...**", buttons=buttons)
        except: pass
        
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": user_sess["user_id"],
        "id": course_id,
        "layer": "1",
        "tileId": "0"
    }
    response = await call_api_async(client_api, endpoint, payload)
    if not response.get("status"):
        await status_msg.edit(f"❌ Failed to load subjects.")
        return
        
    sub_list = response.get("data", {}).get("list", [])
    total_subs = len(sub_list)
    indices = parse_range_input(range_input, total_subs)
    filtered_subs = [sub_list[i - 1] for i in indices]
    total_filtered = len(filtered_subs)
    
    if action_type == "txt":
        all_lectures = []
        for idx, sub in enumerate(filtered_subs, 1):
            sub_id = sub.get("id")
            sub_title = sub.get("title", "Subject")
            
            chap_payload = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "2",
                "subject_id": sub_id
            }
            chap_res = await call_api_async(client_api, endpoint, chap_payload)
            if chap_res.get("status"):
                chap_list = chap_res.get("data", {}).get("list", [])
                for chap in chap_list:
                    chap_id = chap.get("id")
                    chap_title = chap.get("title", "Chapter")
                    
                    lec_payload = {
                        "user_id": user_sess["user_id"],
                        "id": course_id,
                        "layer": "3",
                        "topic_id": chap_id
                    }
                    lec_res = await call_api_async(client_api, endpoint, lec_payload)
                    if lec_res.get("status"):
                        lecs = lec_res.get("data", {}).get("list", [])
                        for l in lecs:
                            l["title"] = f"[{sub_title} - {chap_title}] {l.get('title', 'Unknown')}"
                            all_lectures.append(l)
        if should_delete_status:
            try: await status_msg.delete()
            except: pass
        await generate_and_send_txt(all_lectures, course_id, tile_type, event, f"All {tile_type.upper()}")
        return
        
    for idx, sub in enumerate(filtered_subs, 1):
        if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            break
        sub_title = sub.get("title", "Subject")
        sub_id = sub.get("id")
        await mirror_subject(course_id, tile_type, sub_id, sub_title, event, range_input="all", action_type="mirror", status_msg=status_msg)
        if ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            break
        
    if should_delete_status:
        if not ACTIVE_MIRRORS.get(event.sender_id, {}).get("cancelled"):
            try: await status_msg.edit(f"🏆 **All {tile_type.upper()} subjects mirrored successfully!**", buttons=None)
            except: pass
        else:
            try: await status_msg.delete()
            except: pass

# --- Async Mirror Background Wrappers ---
async def mirror_lec_bg(course_id, lecture_id, timestamp, subject_id, chapter_id, event, action_type="mirror", status_msg=None):
    sender_id = event.sender_id
    ACTIVE_MIRRORS[sender_id] = {"cancelled": False, "process": None}
    try:
        user_sess = get_user_session(sender_id)
        client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
        if status_msg:
            try: await status_msg.edit("⏳ **Resolving lecture details...**")
            except: pass
        endpoint = "courses/exam/get_video_data"
        payload = {
            "user_id": user_sess["user_id"],
            "id": course_id,
            "layer": "3",
            "topic_id": chapter_id
        }
        response = await call_api_async(client_api, endpoint, payload)
        title = "Video Lecture"
        lec_item = None
        index_val = None
        if response.get("status"):
            lec_list = response.get("data", {}).get("list", [])
            try:
                def get_safe_id(x):
                    val = x.get("id") or x.get("lecture_id") or 0
                    try: return int(val)
                    except: return 0
                lec_list = sorted(lec_list, key=get_safe_id)
            except Exception as sort_err:
                print(f"Error sorting lec_list in mirror_lec_bg: {sort_err}")
                
            for idx, lec in enumerate(lec_list, 1):
                if str(lec.get("id")) == str(lecture_id):
                    title = lec.get("title", "Video Lecture")
                    lec_item = lec
                    index_val = idx
                    break
        if action_type == "txt" and lec_item:
            await generate_and_send_txt([lec_item], course_id, "video", event, title, chapter_id=chapter_id, status_msg=status_msg)
        else:
            await mirror_video(course_id, lecture_id, timestamp, title, event, chapter_id=chapter_id, subject_id=subject_id, progress_msg=status_msg, index=index_val)
    finally:
        ACTIVE_MIRRORS.pop(sender_id, None)

async def mirror_ch_bg(course_id, tile_type, subject_id, chapter_id, event, range_input="all", action_type="mirror", status_msg=None):
    sender_id = event.sender_id
    ACTIVE_MIRRORS[sender_id] = {"cancelled": False, "process": None}
    try:
        user_sess = get_user_session(sender_id)
        client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
        if status_msg:
            try: await status_msg.edit("⏳ **Resolving chapter details...**")
            except: pass
        endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
        payload = {
            "user_id": user_sess["user_id"],
            "id": course_id,
            "layer": "2",
            "subject_id": subject_id
        }
        response = await call_api_async(client_api, endpoint, payload)
        chap_title = "Chapter"
        if response.get("status"):
            chap_list = response.get("data", {}).get("list", [])
            for chap in chap_list:
                if str(chap.get("id")) == str(chapter_id):
                    chap_title = chap.get("title", "Chapter")
                    break
        await mirror_chapter(course_id, tile_type, subject_id, chapter_id, chap_title, event, range_input, action_type, status_msg=status_msg)
        if ACTIVE_MIRRORS.get(sender_id, {}).get("cancelled"):
            if status_msg:
                try: await status_msg.edit("❌ **Chapter Mirroring Cancelled by user.** Stopped processing remaining items.", buttons=None)
                except: pass
            else:
                await event.respond("❌ **Chapter Mirroring Cancelled by user.** Stopped processing remaining items.")
        else:
            if status_msg and action_type != "txt":
                try: await status_msg.edit(f"🏆 **Chapter {chap_title} Mirroring Complete!** 🎉", buttons=None)
                except: pass
    finally:
        ACTIVE_MIRRORS.pop(sender_id, None)

async def mirror_s_bg(course_id, tile_type, subject_id, event, range_input="all", action_type="mirror", status_msg=None):
    sender_id = event.sender_id
    ACTIVE_MIRRORS[sender_id] = {"cancelled": False, "process": None}
    try:
        user_sess = get_user_session(sender_id)
        client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
        if status_msg:
            try: await status_msg.edit("⏳ **Resolving subject details...**")
            except: pass
        endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
        payload = {
            "user_id": user_sess["user_id"],
            "id": course_id,
            "layer": "1",
            "tileId": "0"
        }
        response = await call_api_async(client_api, endpoint, payload)
        sub_title = "Subject"
        if response.get("status"):
            sub_list = response.get("data", {}).get("list", [])
            for sub in sub_list:
                if str(sub.get("id")) == str(subject_id):
                    sub_title = sub.get("title", "Subject")
                    break
        await mirror_subject(course_id, tile_type, subject_id, sub_title, event, range_input, action_type, status_msg=status_msg)
        if ACTIVE_MIRRORS.get(sender_id, {}).get("cancelled"):
            if status_msg:
                try: await status_msg.edit("❌ **Subject Mirroring Cancelled by user.** Stopped processing remaining items.", buttons=None)
                except: pass
            else:
                await event.respond("❌ **Subject Mirroring Cancelled by user.** Stopped processing remaining items.")
        else:
            if status_msg and action_type != "txt":
                try: await status_msg.edit(f"🏆 **Subject {sub_title} Mirroring Complete!** 🎉", buttons=None)
                except: pass
    finally:
        ACTIVE_MIRRORS.pop(sender_id, None)

async def mirror_c_bg(course_id, event, action_type="mirror", status_msg=None):
    sender_id = event.sender_id
    ACTIVE_MIRRORS[sender_id] = {"cancelled": False, "process": None}
    try:
        user_sess = get_user_session(sender_id)
        client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
        if status_msg:
            try: await status_msg.edit("⏳ **Resolving course details...**")
            except: pass
        payload = {"user_id": user_sess["user_id"]}
        response = await call_api_async(client_api, "courses/my_courses/get_list_of_my_courses", payload)
        course_title = "Course"
        if response.get("status"):
            course_list = response.get("data", {}).get("course_list", [])
            for course in course_list:
                if str(course.get("id")) == str(course_id):
                    course_title = course.get("title", "Course")
                    break
        await mirror_course(course_id, course_title, event, action_type, status_msg=status_msg)
        if ACTIVE_MIRRORS.get(sender_id, {}).get("cancelled"):
            if status_msg:
                try: await status_msg.edit("❌ **Course Mirroring Cancelled by user.** Stopped processing remaining items.", buttons=None)
                except: pass
            else:
                await event.respond("❌ **Course Mirroring Cancelled by user.** Stopped processing remaining items.")
        else:
            if status_msg and action_type != "txt":
                try: await status_msg.edit(f"🏆 **Entire Course Mirroring Complete for:** {course_title}! 🎉", buttons=None)
                except: pass
    finally:
        ACTIVE_MIRRORS.pop(sender_id, None)

async def mirror_tile_type_bg(course_id, tile_type, event, range_input="all", action_type="mirror", status_msg=None):
    sender_id = event.sender_id
    ACTIVE_MIRRORS[sender_id] = {"cancelled": False, "process": None}
    try:
        if status_msg:
            try: await status_msg.edit(f"⏳ **Preparing to mirror all {tile_type.upper()} subjects...**")
            except: pass
        await mirror_tile_type(course_id, tile_type, event, range_input, action_type, status_msg=status_msg)
        if ACTIVE_MIRRORS.get(sender_id, {}).get("cancelled"):
            if status_msg:
                try: await status_msg.edit(f"❌ **Bulk {tile_type.upper()} Mirroring Cancelled by user.** Stopped processing remaining items.", buttons=None)
                except: pass
            else:
                await event.respond(f"❌ **Bulk {tile_type.upper()} Mirroring Cancelled by user.** Stopped processing remaining items.")
        else:
            if status_msg and action_type != "txt":
                try: await status_msg.edit(f"🏆 **All {tile_type.upper()} subjects mirrored successfully!** 🎉", buttons=None)
                except: pass
    finally:
        ACTIVE_MIRRORS.pop(sender_id, None)

async def mirror_course_txt_bg(course_id, tile_type, event, status_msg=None):
    sender_id = event.sender_id
    ACTIVE_MIRRORS[sender_id] = {"cancelled": False, "process": None}
    try:
        user_sess = get_user_session(sender_id)
        client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
        
        # Fetch course title
        payload = {"user_id": user_sess["user_id"], "id": course_id}
        response = await call_api_async(client_api, "courses/exam/get_basic_data", payload)
        course_title = "Course"
        tiles = []
        if response.get("status"):
            course_title = response.get("data", {}).get("basic", {}).get("title", "Course")
            tiles = response.get("data", {}).get("tiles", [])
            
        if status_msg is None:
            status_msg = await event.respond("⏳ **Compiling entire batch link sheet...** This may take a while.")
        else:
            try: await status_msg.edit("⏳ **Compiling entire batch link sheet...** This may take a while.")
            except: pass
            
        types_to_crawl = ["video", "pdf"] if tile_type == "all" else [tile_type]
        all_items = []
        
        for t_type in types_to_crawl:
            endpoint = "courses/exam/get_video_data" if t_type == "video" else "courses/exam/get_pdf_data"
            
            # Find relevant tiles for this type
            relevant_tiles = [tile for tile in tiles if tile.get("type") == t_type]
            if not relevant_tiles:
                relevant_tiles = [{"id": "0"}]
                
            for tile in relevant_tiles:
                tile_id = str(tile.get("id") or "0")
                sub_payload = {
                    "user_id": user_sess["user_id"],
                    "id": course_id,
                    "layer": "1",
                    "tileId": tile_id
                }
                sub_response = await call_api_async(client_api, endpoint, sub_payload)
                if sub_response.get("status"):
                    sub_list = sub_response.get("data", {}).get("list", [])
                    for sub in sub_list:
                        if ACTIVE_MIRRORS.get(sender_id, {}).get("cancelled"):
                            break
                        sub_id = sub.get("id")
                        sub_title = sub.get("title", "Subject")
                        
                        chap_payload = {
                            "user_id": user_sess["user_id"],
                            "id": course_id,
                            "layer": "2",
                            "subject_id": sub_id
                        }
                        chap_res = await call_api_async(client_api, endpoint, chap_payload)
                        if chap_res.get("status"):
                            chap_list = chap_res.get("data", {}).get("list", [])
                            for chap in chap_list:
                                if ACTIVE_MIRRORS.get(sender_id, {}).get("cancelled"):
                                    break
                                chap_id = chap.get("id")
                                chap_title = chap.get("title", "Chapter")
                                
                                lec_payload = {
                                    "user_id": user_sess["user_id"],
                                    "id": course_id,
                                    "layer": "3",
                                    "topic_id": chap_id
                                }
                                lec_res = await call_api_async(client_api, endpoint, lec_payload)
                                if lec_res.get("status"):
                                    lecs = lec_res.get("data", {}).get("list", [])
                                    for l in lecs:
                                        l["title"] = f"[{sub_title} - {chap_title}] {l.get('title', 'Unknown')}"
                                        # Store type info to differentiate in generate_and_send_txt
                                        l["tile_type"] = t_type
                                        all_items.append(l)
                                        
        if all_items and not ACTIVE_MIRRORS.get(sender_id, {}).get("cancelled"):
            await generate_and_send_txt(all_items, course_id, tile_type, event, f"{course_title}", status_msg=status_msg)
        else:
            if ACTIVE_MIRRORS.get(sender_id, {}).get("cancelled"):
                try: await status_msg.edit("❌ **Cancelled by user.**", buttons=None)
                except: pass
            else:
                try: await status_msg.edit("ℹ️ **No items found to extract.**", buttons=None)
                except: pass
    finally:
        ACTIVE_MIRRORS.pop(sender_id, None)

# --- Decryption Utilities ---
def decrypt_meta_link(meta_encrypted, token):
    try:
        token_parts = token.split("_")
        val = int(token_parts[2]) + 200000
        j = f"0_0_{val}"
        
        j_parts = j.split("_")
        third_part = j_parts[2][:16]
        
        key_alphabet = "!*@#)($^%1fgv&C="
        key = "".join([key_alphabet[int(c)] for c in third_part]).encode('utf-8')
        
        iv_alphabet = r"?\:><{}@#Vjekl/4"
        iv = "".join([iv_alphabet[int(c)] for c in third_part]).encode('utf-8')
        
        encrypted_base64 = meta_encrypted.split(":")[0]
        ciphertext = base64.b64decode(encrypted_base64)
        
        cipher = AES.new(key, AES.MODE_CBC, iv)
        decrypted_bytes = cipher.decrypt(ciphertext)
        
        decrypted_str = decrypted_bytes.decode('utf-8', errors='ignore').strip()
        start_idx = decrypted_str.find("{")
        end_idx = decrypted_str.rfind("}")
        if start_idx != -1 and end_idx != -1:
            decrypted_str = decrypted_str[start_idx:end_idx+1]
        return json.loads(decrypted_str)
    except Exception as e:
        return {"error": str(e)}

def fix_live_m3u8_url(url, quality=None):
    if not url:
        return url
    if "liveclasses.cloud-front.in/live/T_" in url:
        match = re.search(r'T_(\d+)', url)
        if match:
            stream_id = match.group(1)
            try:
                starttime_epoch = int(stream_id[:10])
                endtime_epoch = starttime_epoch + 7776000
            except ValueError:
                return url
            
            q_str = None
            if quality and str(quality).lower().strip() != "unknown":
                q_str = str(quality).lower().strip()
                if not q_str.endswith('p'):
                    q_str += 'p'
            else:
                frag_match = re.search(r'_appxabr-Frag(\d+)', url)
                if frag_match:
                    frag_num = int(frag_match.group(1))
                    if frag_num == 1:
                        q_str = "240p"
                    elif frag_num == 2:
                        q_str = "360p"
                    elif frag_num == 3 or frag_num == 5:
                        q_str = "480p"
                    elif frag_num == 8 or frag_num == 7:
                        q_str = "720p"
                    else:
                        q_str = "480p"
                else:
                    q_str = "480p"
                    
            fixed_url = (
                f"https://liveclasses.cloud-front.in/live/T_{stream_id}.m3u8"
                f"?starttime_epoch={starttime_epoch}"
                f"&endtime_epoch={endtime_epoch}"
                f"&mode=1&timeshift=1"
                f"&txCodecTempName={q_str}"
            )
            return fixed_url
    return url

def extract_stream_id(text):
    # Match T_ followed by digits (like T_1720800000)
    match = re.search(r'T_\d+', text)
    if match:
        return match.group(0)
    return None

async def search_live_stream_across_courses(tg_user_id, stream_id, event, status_msg):
    user_sess = get_user_session(tg_user_id)
    if not user_sess.get("jwt") or not user_sess.get("user_id"):
        await status_msg.edit("❌ **Error:** You are not logged in! Please use `/login` first.")
        return
        
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    # Fetch purchased courses
    await status_msg.edit("⏳ **Fetching purchased courses...**")
    payload = {"user_id": user_sess["user_id"]}
    courses_res = await call_api_async(client_api, "courses/my_courses/get_list_of_my_courses", payload)
    
    if not courses_res.get("status"):
        await status_msg.edit(f"❌ **Failed to fetch courses:** {courses_res.get('message')}")
        return
        
    course_list = courses_res.get("data", {}).get("course_list", [])
    if not course_list:
        await status_msg.edit("❌ **No purchased courses found.**")
        return
        
    await status_msg.edit(f"🔍 Found {len(course_list)} courses. Searching for live stream `{stream_id}`...")
    
    match_found = False
    
    for course in course_list:
        course_id = course.get("id")
        course_title = course.get("title")
        
        # Check if course has video tab
        await status_msg.edit(f"🔍 Checking course: **{course_title}**...")
        basic_payload = {"user_id": user_sess["user_id"], "id": course_id}
        basic_res = await call_api_async(client_api, "courses/exam/get_basic_data", basic_payload)
        if not basic_res.get("status"):
            continue
            
        tiles = basic_res.get("data", {}).get("tiles", [])
        has_video = any(tile.get("type") == "video" for tile in tiles)
        if not has_video:
            continue
            
        # Fetch subjects
        sub_payload = {
            "user_id": user_sess["user_id"],
            "id": course_id,
            "layer": "1",
            "tileId": "0"
        }
        sub_res = await call_api_async(client_api, "courses/exam/get_video_data", sub_payload)
        if not sub_res.get("status"):
            continue
            
        subjects = sub_res.get("data", {}).get("list", [])
        for sub in subjects:
            sub_id = sub.get("id")
            sub_title = sub.get("title")
            
            await status_msg.edit(f"🔍 Searching subject: **{sub_title}** in **{course_title}**...")
            
            # Fetch chapters
            chap_payload = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "2",
                "subject_id": sub_id
            }
            chap_res = await call_api_async(client_api, "courses/exam/get_video_data", chap_payload)
            if not chap_res.get("status"):
                continue
                
            chapters = chap_res.get("data", {}).get("list", [])
            for chap in chapters:
                chap_id = chap.get("id")
                chap_title = chap.get("title")
                
                # Fetch lectures
                lec_payload = {
                    "user_id": user_sess["user_id"],
                    "id": course_id,
                    "layer": "3",
                    "topic_id": chap_id
                }
                lec_res = await call_api_async(client_api, "courses/exam/get_video_data", lec_payload)
                if not lec_res.get("status"):
                    continue
                    
                lectures = lec_res.get("data", {}).get("list", [])
                for lec in lectures:
                    lec_id = lec.get("id")
                    lec_title = lec.get("title")
                    dfile_url = lec.get("dfile_url", "")
                    token = lec.get("token", "")
                    
                    if stream_id in dfile_url or stream_id in token:
                        await status_msg.edit(f"✨ **FOUND MATCHING LECTURE!** ✨\n\n• **Course:** {course_title}\n• **Subject:** {sub_title}\n• **Chapter:** {chap_title}\n• **Lecture:** {lec_title}\n\nResolving playback links, please wait...")
                        
                        # Decrypt and show options
                        timestamp = ""
                        if token and "_" in token:
                            parts = token.split("_")
                            if len(parts) >= 3:
                                timestamp = parts[2]
                        
                        if not timestamp:
                            timestamp = str(int(time.time()))
                            
                        # Call decrypt_lecture_details helper
                        await decrypt_lecture_details(event, course_id, lec_id, timestamp, sub_id, chap_id)
                        
                        # Delete the searching status message
                        try:
                            await status_msg.delete()
                        except:
                            pass
                        
                        match_found = True
                        break
                if match_found:
                    break
            if match_found:
                break
        if match_found:
            break
            
    if not match_found:
        await status_msg.edit(f"❌ **No matching lecture found** for stream ID `{stream_id}` in any of your purchased courses.")

def get_upload_chat(event):
    user_sess = get_user_session(event.sender_id)
    chat_target = user_sess.get("upload_channel_id")
    if chat_target:
        try:
            return int(chat_target)
        except ValueError:
            pass
    return event.chat_id

# --- Caching and Range Utilities ---
COURSES_CACHE = {}  # {course_id: course_title}
SUBJECTS_CACHE = {}  # {(course_id, tile_type, subject_id): subject_title}
CHAPTERS_CACHE = {}  # {(course_id, tile_type, subject_id, chapter_id): chapter_title}
STATIC_COURSES_MAPPING = {}

def load_static_batches():
    import os
    file_path = r"f:\mains mentorship\sanskriti_batches_300_plus.txt"
    if not os.path.exists(file_path):
        file_path = "sanskriti_batches_300_plus.txt"
    if not os.path.exists(file_path):
        print(f"Warning: static batches file not found")
        return
    try:
        current_id = None
        with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                line = line.strip()
                if line.startswith("Course ID"):
                    parts = line.split(":", 1)
                    if len(parts) == 2:
                        current_id = parts[1].strip()
                elif line.startswith("Course Name") and current_id:
                    parts = line.split(":", 1)
                    if len(parts) == 2:
                        STATIC_COURSES_MAPPING[current_id] = parts[1].strip()
                        current_id = None
        print(f"Loaded {len(STATIC_COURSES_MAPPING)} static batch names from {file_path}")
    except Exception as e:
        print(f"Error loading static batches mapping: {e}")

# Load static mapping at boot time
load_static_batches()

async def get_course_subject_chapter_titles(course_id, tile_type, subject_id, chapter_id, tg_user_id):
    user_sess = get_user_session(tg_user_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    course_title = STATIC_COURSES_MAPPING.get(str(course_id))
    if not course_title:
        course_title = COURSES_CACHE.get(str(course_id))
        
    if not course_title:
        payload = {"user_id": user_sess["user_id"]}
        res = await call_api_async(client_api, "courses/my_courses/get_list_of_my_courses", payload)
        if res.get("status"):
            for c in res.get("data", {}).get("course_list", []):
                COURSES_CACHE[str(c.get("id"))] = c.get("title")
        course_title = COURSES_CACHE.get(str(course_id), "Sanskriti Course")
        
    subject_title = "General"
    if subject_id:
        subject_title = SUBJECTS_CACHE.get((str(course_id), tile_type, str(subject_id)))
        if not subject_title:
            endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
            payload = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "1",
                "tileId": "0"
            }
            res = await call_api_async(client_api, endpoint, payload)
            if res.get("status"):
                for s in res.get("data", {}).get("list", []):
                    SUBJECTS_CACHE[(str(course_id), tile_type, str(s.get("id")))] = s.get("title")
        subject_title = SUBJECTS_CACHE.get((str(course_id), tile_type, str(subject_id)), "General")
        
    chapter_title = "General"
    if chapter_id:
        chapter_title = CHAPTERS_CACHE.get((str(course_id), tile_type, str(subject_id), str(chapter_id)))
        if not chapter_title:
            endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
            payload = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "2",
                "subject_id": subject_id
            }
            res = await call_api_async(client_api, endpoint, payload)
            if res.get("status"):
                for ch in res.get("data", {}).get("list", []):
                    CHAPTERS_CACHE[(str(course_id), tile_type, str(subject_id), str(ch.get("id")))] = ch.get("title")
        chapter_title = CHAPTERS_CACHE.get((str(course_id), tile_type, str(subject_id), str(chapter_id)), "General")
        
    return course_title, subject_title, chapter_title

async def get_course_subject_titles(course_id, tile_type, subject_id, tg_user_id):
    user_sess = get_user_session(tg_user_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    course_title = STATIC_COURSES_MAPPING.get(str(course_id))
    if not course_title:
        course_title = COURSES_CACHE.get(str(course_id))
        
    if not course_title:
        payload = {"user_id": user_sess["user_id"]}
        res = await call_api_async(client_api, "courses/my_courses/get_list_of_my_courses", payload)
        if res.get("status"):
            for c in res.get("data", {}).get("course_list", []):
                COURSES_CACHE[str(c.get("id"))] = c.get("title")
        course_title = COURSES_CACHE.get(str(course_id), "Sanskriti Course")
        
    subject_title = None
    if subject_id:
        subject_title = SUBJECTS_CACHE.get((str(course_id), tile_type, str(subject_id)))
        if not subject_title:
            endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
            payload = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "1",
                "tileId": "0"
            }
            res = await call_api_async(client_api, endpoint, payload)
            if res.get("status"):
                for s in res.get("data", {}).get("list", []):
                    SUBJECTS_CACHE[(str(course_id), tile_type, str(s.get("id")))] = s.get("title")
        subject_title = SUBJECTS_CACHE.get((str(course_id), tile_type, str(subject_id)), "General")
    return course_title, subject_title or "General"

def parse_range_input(range_str, total_count):
    range_str = range_str.strip().lower()
    if not range_str or range_str == 'all' or range_str == 'txt':
        return list(range(1, total_count + 1))
        
    indices = set()
    range_str = re.sub(r'\s+', '', range_str)
    
    parts = range_str.split(',')
    for part in parts:
        if '-' in part:
            sub_parts = part.split('-')
            if len(sub_parts) == 2:
                start_str, end_str = sub_parts[0], sub_parts[1]
                if start_str and not end_str:
                    try:
                        start = int(start_str)
                        indices.update(range(start, total_count + 1))
                    except ValueError:
                        pass
                elif not start_str and end_str:
                    try:
                        end = int(end_str)
                        indices.update(range(1, min(end, total_count) + 1))
                    except ValueError:
                        pass
                elif start_str and end_str:
                    try:
                        start = int(start_str)
                        end = int(end_str)
                        indices.update(range(start, min(end, total_count) + 1))
                    except ValueError:
                        pass
        else:
            try:
                val = int(part)
                if 1 <= val <= total_count:
                    indices.add(val)
            except ValueError:
                pass
                
    if not indices:
        return list(range(1, total_count + 1))
        
    return sorted(list(indices))

async def generate_and_send_txt(lec_items, course_id, tile_type, event, title_name, chapter_id=None, status_msg=None):
    sender_id = event.sender_id
    should_delete_status = False
    if status_msg is None:
        status_msg = await event.respond("⏳ **Generating links text file...** Please wait.")
        should_delete_status = True
    else:
        try: await status_msg.edit("⏳ **Generating links text file...** Please wait.")
        except: pass
    
    lines = []
    lines.append(f"📚 {title_name} - Links List")
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    lines.append(f"Course ID: {course_id}")
    lines.append(f"Type: {tile_type.upper()}")
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n")
    
    total = len(lec_items)
    success_count = 0
    
    for idx, lec in enumerate(lec_items, 1):
        title = lec.get("title", "Unknown")
        item_id = lec.get("id")
        
        # Determine the item type dynamically
        item_tile_type = lec.get("tile_type") or tile_type
        
        if item_tile_type == "video":
            token = lec.get("token")
            if token and "_" in token:
                parts = token.split("_")
                lec_id = parts[0]
                timestamp = parts[2]
                
                m3u8_url, err = await get_lecture_m3u8_url(course_id, lec_id, timestamp, sender_id, chapter_id=chapter_id)
                if m3u8_url:
                    lines.append(f"{idx}. {title}")
                    lines.append(f"   ID: {lec_id}")
                    lines.append(f"   Link: {m3u8_url}")
                    lines.append(f"   Referer: https://player.akamai.net.in/")
                    lines.append("")
                    success_count += 1
                else:
                    lines.append(f"{idx}. {title} (FAILED to resolve: {err or 'Unknown'})")
                    lines.append("")
            else:
                dfile_url = lec.get("dfile_url")
                if dfile_url:
                    fixed = fix_live_m3u8_url(dfile_url, "480")
                    lines.append(f"{idx}. {title}")
                    lines.append(f"   ID: {item_id}")
                    lines.append(f"   Link: {fixed}")
                    lines.append(f"   Referer: https://player.akamai.net.in/")
                    lines.append("")
                    success_count += 1
                else:
                    lines.append(f"{idx}. {title} (No token/dfile_url)")
                    lines.append("")
        else:
            file_url = lec.get("file_url")
            if file_url:
                lines.append(f"{idx}. {title}")
                lines.append(f"   ID: {item_id}")
                lines.append(f"   Link: {file_url}")
                lines.append("")
                success_count += 1
            else:
                lines.append(f"{idx}. {title} (No file URL)")
                lines.append("")
                
        if idx % 10 == 0 or idx == total:
            try:
                await status_msg.edit(f"⏳ **Resolving links:** {idx}/{total} items processed...")
            except:
                pass
                
    safe_title = sanitize_filename(title_name)
    txt_filename = f"{safe_title}_{tile_type}_links.txt"
    file_path = os.path.join(TEMP_DIR, txt_filename)
    
    with open(file_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
        
    await client.send_file(
        event.chat_id,
        file_path,
        caption=f"📂 **Links file for:** {title_name}\nResolved {success_count} / {total} items successfully."
    )
    
    if should_delete_status:
        try:
            await status_msg.delete()
        except:
            pass
    else:
        try:
            await status_msg.edit(f"✅ **Links file generated and sent:** {title_name}")
        except:
            pass
        
    if os.path.exists(file_path):
        try:
            os.remove(file_path)
        except:
            pass

# --- Helper: Edit or Send New ---
async def edit_or_respond(event, text, buttons=None):
    try:
        if hasattr(event, 'data') and event.data:
            await event.edit(text, buttons=buttons, link_preview=False)
        else:
            await event.respond(text, buttons=buttons, link_preview=False)
    except Exception:
        await event.respond(text, buttons=buttons, link_preview=False)

# --- JWT Parsing Utilities ---
def decode_jwt_payload(token):
    try:
        parts = token.split(".")
        if len(parts) >= 2:
            payload_b64 = parts[1]
            payload_b64 += "=" * ((4 - len(payload_b64) % 4) % 4)
            import base64
            payload_bytes = base64.urlsafe_b64decode(payload_b64.encode('utf-8'))
            return json.loads(payload_bytes.decode('utf-8'))
    except Exception:
        pass
    return {}

def parse_jwt_details(jwt_token):
    payload = decode_jwt_payload(jwt_token)
    # Check root keys
    user_id = payload.get("id") or payload.get("user_id") or payload.get("sub")
    user_name = payload.get("name") or payload.get("user_name") or payload.get("username")
    mobile = payload.get("mobile") or payload.get("phone")
    
    # Check nested "data" or "user" keys
    if not user_id:
        for key in ["data", "user", "user_data"]:
            if isinstance(payload.get(key), dict):
                sub_data = payload[key]
                user_id = user_id or sub_data.get("id") or sub_data.get("user_id")
                user_name = user_name or sub_data.get("name") or sub_data.get("user_name")
                mobile = mobile or sub_data.get("mobile") or sub_data.get("phone")
                
    return str(user_id or ""), str(user_name or ""), str(mobile or "")

# --- Render Menus ---
async def show_main_menu(event):
    user_sess = get_user_session(event.sender_id)
    status = "🔑 Logged In" if user_sess.get("jwt") else "❌ Not Logged In"
    
    text = (
        "🌟 **SANSKRITI IAS - TELEGRAM BOT** 🌟\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"👤 **User:** `{user_sess.get('user_name') or 'N/A'}`\n"
        f"🟢 **Status:** {status}\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "Choose an option below to navigate:"
    )
    
    buttons = [
        [Button.inline("📚 Courses", b"menu_courses"), Button.inline("👤 Profile", b"menu_profile")],
        [Button.inline("🔑 Guided Login Wizard", b"menu_wizard_login")],
        [Button.inline("🎫 Get JWT Token", b"menu_get_token"), Button.inline("📥 Login with Token", b"menu_login_token")],
        [Button.inline("📞 Set Mobile", b"menu_set_mobile"), Button.inline("⚙️ Set Device ID", b"menu_set_devid")],
        [Button.inline("🔑 Login Password", b"menu_login"), Button.inline("🔄 Reset Password OTP", b"menu_reset_otp")]
    ]
        
    await edit_or_respond(event, text, buttons)

async def show_profile(event):
    config = load_config()
    user_sess = get_user_session(event.sender_id)
    owner_id = config.get("tg_owner_id")
    is_owner = (event.sender_id == owner_id)
    
    allowed_users_str = ", ".join([f"`{uid}`" for uid in config.get("allowed_users", [])]) or "None"
    
    text = (
        "👤 **Sanskriti IAS - Profile Details** 👤\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• **Name:** {user_sess.get('user_name') or 'N/A'}\n"
        f"• **User ID:** `{user_sess.get('user_id') or 'N/A'}`\n"
        f"• **Mobile:** `{user_sess.get('mobile') or 'N/A'}`\n"
        f"• **Device ID:** `{user_sess.get('device_id') or 'N/A'}`\n"
        f"• **Telegram Owner Lock ID:** `{owner_id}`\n"
        f"• **Allowed Users:** {allowed_users_str}\n"
        "━━━━━━━━━━━━━━━━━━━━━━"
    )
    
    buttons = []
    if is_owner:
        buttons.append([Button.inline("👥 Manage Allowed Users", b"menu_manage_users")])
        buttons.append([Button.inline("⚙️ Change Admin ID", b"menu_set_admin")])
        
    buttons.append([Button.inline("🔙 Back to Main Menu", b"menu")])
    await edit_or_respond(event, text, buttons)

async def show_courses(event):
    user_sess = get_user_session(event.sender_id)
    if not user_sess.get("jwt") or not user_sess.get("user_id"):
        await edit_or_respond(
            event, 
            "❌ **Error:** You are not logged in! Please login first using the password option on the main menu.",
            [[Button.inline("🔙 Back to Menu", b"menu")]]
        )
        return
        
    await edit_or_respond(event, "⏳ Fetching purchased courses list...")
    
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    payload = {"user_id": user_sess["user_id"]}
    response = await call_api_async(client_api, "courses/my_courses/get_list_of_my_courses", payload)
    
    if response.get("status"):
        course_list = response.get("data", {}).get("course_list", [])
        if not course_list:
            await edit_or_respond(event, "No purchased courses found.", [[Button.inline("🔙 Back", b"menu")]])
        else:
            text = "📚 **My Purchased Courses** 📚\nSelect a course below:"
            buttons = []
            for course in course_list:
                title = course.get('title', 'Unknown Course')
                # Truncate title to ensure it fits in button constraints
                title_short = title[:30] + "..." if len(title) > 33 else title
                c_id = course.get('id')
                buttons.append([Button.inline(f"🎓 {title_short}", f"c_{c_id}".encode())])
            
            buttons.append([Button.inline("🔙 Back to Main Menu", b"menu")])
            await edit_or_respond(event, text, buttons)
    else:
        await edit_or_respond(
            event, 
            f"❌ **Failed to load courses:** {response.get('message')}", 
            [[Button.inline("🔙 Back", b"menu")]]
        )

async def show_course_options(event, course_id):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    payload = {"user_id": user_sess["user_id"], "id": course_id}
    
    await edit_or_respond(event, "⏳ Fetching course structure...")
    response = await call_api_async(client_api, "courses/exam/get_basic_data", payload)
    
    if not response.get("status"):
        await edit_or_respond(event, "❌ Error loading course details.", [[Button.inline("🔙 Back", b"menu_courses")]])
        return
        
    tiles = response.get("data", {}).get("tiles", [])
    
    basic_info = response.get("data", {}).get("basic", {})
    course_title = basic_info.get("title", f"Course ID: {course_id}")
    is_purchased = response.get("data", {}).get("is_purchased", "0")
    purchase_status = "✅ Purchased" if is_purchased == "1" else "❌ Not Purchased (Direct Navigation Active)"
    
    text = (
        f"📚 **Course:** {course_title}\n"
        f"🔑 **Status:** {purchase_status}\n\n"
        f"📂 **Course Content Sections** 📂\nSelect content type:"
    )
    buttons = []
    
    # Display the actual tiles dynamically
    has_video = False
    has_pdf = False
    for tile in tiles:
        t_type = tile.get("type")
        tile_name = tile.get("tile_name", "Content")
        tile_id = tile.get("id")
        if t_type == "video":
            buttons.append([Button.inline(f"🎥 {tile_name}", f"tile_{course_id}_video_{tile_id}".encode())])
            has_video = True
        elif t_type == "pdf":
            buttons.append([Button.inline(f"📄 {tile_name}", f"tile_{course_id}_pdf_{tile_id}".encode())])
            has_pdf = True
            
    # Always fallback to default Video and PDF options if no tiles are found in basic info
    if not has_video:
        buttons.append([Button.inline("🎥 Video Classes", f"t_{course_id}_video".encode())])
    if not has_pdf:
        buttons.append([Button.inline("📄 PDF Lecture Notes", f"t_{course_id}_pdf".encode())])
        
    # Add Course Mirroring and TXT Export buttons
    buttons.append([Button.inline("📥 Mirror Entire Course to TG", f"m_c_{course_id}".encode())])
    buttons.append([Button.inline("📄 Export Course Content (TXT)", f"txt_course_{course_id}_all".encode())])
    
    buttons.append([Button.inline("🔙 Back to Courses", b"menu_courses")])
    await edit_or_respond(event, text, buttons)

async def show_subjects(event, course_id, tile_type, tile_id="0"):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": user_sess["user_id"],
        "id": course_id,
        "layer": "1",
        "tileId": tile_id
    }
    
    await edit_or_respond(event, f"⏳ Fetching subjects for {tile_type.upper()}...")
    response = await call_api_async(client_api, endpoint, payload)
    
    if not response.get("status"):
        await edit_or_respond(event, "❌ Failed to load subjects.", [[Button.inline("🔙 Back", f"c_{course_id}".encode())]])
        return
        
    sub_list = response.get("data", {}).get("list", [])
    if not sub_list:
        await edit_or_respond(event, "No subjects found.", [[Button.inline("🔙 Back", f"c_{course_id}".encode())]])
        return
        
    text = f"📚 **Subjects List ({tile_type.upper()})** 📚"
    buttons = []
    for sub in sub_list:
        title = sub.get("title", "Unknown")
        title_short = title[:30] + "..." if len(title) > 33 else title
        sub_id = sub.get("id")
        buttons.append([Button.inline(f"📂 {title_short}", f"s_{course_id}_{tile_type}_{sub_id}".encode())])
        
    # Add Mirror button
    buttons.append([
        Button.inline("📥 Mirror All Subjects to TG", f"m_s_{course_id}_{tile_type}".encode()),
        Button.inline("📄 Get Batch TXT Sheet", f"txt_course_{course_id}_{tile_type}".encode())
    ])
    buttons.append([Button.inline("🔙 Back", f"c_{course_id}".encode())])
    await edit_or_respond(event, text, buttons)

async def show_chapters(event, course_id, tile_type, subject_id):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": user_sess["user_id"],
        "id": course_id,
        "layer": "2",
        "subject_id": subject_id
    }
    
    await edit_or_respond(event, "⏳ Fetching chapters list...")
    response = await call_api_async(client_api, endpoint, payload)
    
    if not response.get("status"):
        await edit_or_respond(event, "❌ Failed to load chapters.", [[Button.inline("🔙 Back", f"t_{course_id}_{tile_type}".encode())]])
        return
        
    chap_list = response.get("data", {}).get("list", [])
    if not chap_list:
        await edit_or_respond(event, "No chapters found.", [[Button.inline("🔙 Back", f"t_{course_id}_{tile_type}".encode())]])
        return
        
    text = "📖 **Chapters List** 📖"
    buttons = []
    for chap in chap_list:
        title = chap.get("title", "Unknown")
        title_short = title[:30] + "..." if len(title) > 33 else title
        chap_id = chap.get("id")
        buttons.append([Button.inline(f"📖 {title_short}", f"ch_{course_id}_{tile_type}_{subject_id}_{chap_id}".encode())])
        
    # Add Mirror button for this Subject (mirrors all chapters)
    buttons.append([Button.inline("📥 Mirror This Subject to TG", f"m_s_{course_id}_{tile_type}_{subject_id}".encode())])
    buttons.append([Button.inline("🔙 Back", f"t_{course_id}_{tile_type}".encode())])
    await edit_or_respond(event, text, buttons)

async def show_lectures(event, course_id, tile_type, subject_id, chapter_id):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    endpoint = "courses/exam/get_video_data" if tile_type == "video" else "courses/exam/get_pdf_data"
    payload = {
        "user_id": user_sess["user_id"],
        "id": course_id,
        "layer": "3",
        "topic_id": chapter_id
    }
    
    await edit_or_respond(event, "⏳ Fetching lectures list...")
    response = await call_api_async(client_api, endpoint, payload)
    
    if not response.get("status"):
        await edit_or_respond(event, "❌ Failed to load lectures.", [[Button.inline("🔙 Back", f"s_{course_id}_{tile_type}_{subject_id}".encode())]])
        return
        
    lec_list = response.get("data", {}).get("list", [])
    if not lec_list:
        await edit_or_respond(event, "No lectures/files found.", [[Button.inline("🔙 Back", f"s_{course_id}_{tile_type}_{subject_id}".encode())]])
        return
        
    text = f"📹 **Lectures & Material ({tile_type.upper()})** 📹"
    buttons = []
    for lec in lec_list:
        title = lec.get("title", "Unknown")
        title_short = title[:30] + "..." if len(title) > 33 else title
        
        if tile_type == "video":
            token = lec.get("token")
            # Parse token: {lecture_id}_0_{timestamp}
            # Save bytes space by extracting timestamp part
            if token and "_" in token:
                parts = token.split("_")
                if len(parts) >= 3:
                    lec_id = parts[0]
                    timestamp = parts[2]
                    # Format callback: lec_{course_id}_{lecture_id}_{timestamp}_{subject_id}_{chapter_id}
                    callback_data = f"lec_{course_id}_{lec_id}_{timestamp}_{subject_id}_{chapter_id}"
                    buttons.append([Button.inline(f"▶️ {title_short}", callback_data.encode())])
        else:
            file_url = lec.get("file_url")
            pdf_id = lec.get("id")
            if file_url:
                # Format callback: pdf_{course_id}_{pdf_id}_{subject_id}_{chapter_id}
                callback_data = f"pdf_{course_id}_{pdf_id}_{subject_id}_{chapter_id}"
                buttons.append([
                    Button.inline(f"📄 {title_short}", callback_data.encode())
                ])
                
    # Add Mirror button for this Chapter (mirrors all lectures)
    buttons.append([Button.inline("📥 Mirror This Chapter to TG", f"m_ch_{course_id}_{tile_type}_{subject_id}_{chapter_id}".encode())])
    buttons.append([Button.inline("🔙 Back", f"s_{course_id}_{tile_type}_{subject_id}".encode())])
    await edit_or_respond(event, text, buttons)

async def decrypt_lecture_details(event, course_id, lecture_id, timestamp, subject_id, chapter_id):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    token = f"{lecture_id}_0_{timestamp}"
    
    await edit_or_respond(event, f"⏳ Decrypting Lecture token `{token}`...")
    
    payload = {
        "name": token,
        "course_id": course_id,
        "tile_id": "0",
        "type": "video",
        "device_id": user_sess["device_id"],
        "device_type": "1",
        "mobile": user_sess["mobile"]
    }
    
    response = await call_api_async(client_api, "video_file_uploader/get_dist_links", payload)
    if not response.get("status"):
        # Fallback: if not purchased, try to extract dfile_url from the lectures list
        lec_payload = {
            "user_id": user_sess["user_id"],
            "id": course_id,
            "layer": "3",
            "topic_id": chapter_id
        }
        res_lec = await call_api_async(client_api, "courses/exam/get_video_data", lec_payload)
        dfile_url = None
        if res_lec.get("status"):
            lec_list = res_lec.get("data", {}).get("list", [])
            for lec in lec_list:
                if str(lec.get("id")) == str(lecture_id):
                    dfile_url = lec.get("dfile_url")
                    break
        
        if dfile_url:
            text = (
                "🔓 **LECTURE STREAM (PREVIEW/FREE LAYER) - DECRYPTED** 🔓\n"
                "━━━━━━━━━━━━━━━━━━━━━━\n"
                "🎬 **M3U8 Streaming Links:**\n"
            )
            for quality in ["240", "360", "480", "720"]:
                fixed = fix_live_m3u8_url(dfile_url, quality)
                text += f"• **{quality}p:**\n`{fixed}`\n"
                
            text += (
                "━━━━━━━━━━━━━━━━━━━━━━\n"
                "⚠️ **IMPORTANT:** In order to stream or download, set the `Referer` header to:\n"
                "`https://player.akamai.net.in/`"
            )
            back_callback = f"ch_{course_id}_video_{subject_id}_{chapter_id}"
            mirror_callback = f"m_lec_{course_id}_{lecture_id}_{timestamp}_{subject_id}_{chapter_id}"
            txt_callback = f"txt_lec_{course_id}_{lecture_id}_{timestamp}_{subject_id}_{chapter_id}"
            buttons = [
                [Button.inline("📥 Mirror Video to Telegram", mirror_callback.encode())],
                [Button.inline("📄 Get TXT Link Sheet", txt_callback.encode())],
                [Button.inline("🔙 Back to Lectures", back_callback.encode())]
            ]
            await edit_or_respond(event, text, buttons)
            return
            
        await edit_or_respond(
            event, 
            f"❌ **Server Error:** {response.get('message')}", 
            [[Button.inline("🔙 Back to Lectures", f"ch_{course_id}_video_{subject_id}_{chapter_id}".encode())]]
        )
        return
        
    data = response.get("data", {})
    meta = data.get("meta", "")
    
    if not meta:
        direct_link = data.get("link", "")
        fixed_direct = fix_live_m3u8_url(direct_link)
        text = "🎬 **Direct Play Link (No Decryption Meta):**\n"
        if fixed_direct:
            text += f"`{fixed_direct}`\n"
        else:
            text += "No streaming link returned by server.\n"
        
        back_callback = f"ch_{course_id}_video_{subject_id}_{chapter_id}"
        mirror_callback = f"m_lec_{course_id}_{lecture_id}_{timestamp}_{subject_id}_{chapter_id}"
        txt_callback = f"txt_lec_{course_id}_{lecture_id}_{timestamp}_{subject_id}_{chapter_id}"
        buttons = [
            [Button.inline("📥 Mirror Video to Telegram", mirror_callback.encode())],
            [Button.inline("📄 Get TXT Link Sheet", txt_callback.encode())],
            [Button.inline("🔙 Back to Lectures", back_callback.encode())]
        ]
        await edit_or_respond(event, text, buttons)
        return
        
    decrypted = decrypt_meta_link(meta, token)
    if "error" in decrypted:
        await edit_or_respond(
            event,
            f"❌ **Decryption Error:** {decrypted['error']}",
            [[Button.inline("🔙 Back to Lectures", f"ch_{course_id}_video_{subject_id}_{chapter_id}".encode())]]
        )
        return
        
    text = (
        "🔓 **LECTURE STREAM DECRYPTED** 🔓\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
    )
    
    # Add Streaming Playlists (m3u8)
    links = decrypted.get("link", [])
    if links:
        text += "🎬 **M3U8 Streaming Links:**\n"
        for idx, link in enumerate(links, 1):
            quality = link.get('title', 'Unknown')
            url = link.get('url', '')
            fixed_url = fix_live_m3u8_url(url, quality)
            text += f"• **{quality}p:**\n`{fixed_url}`\n"
            
    # Add Download links (mp4)
    downloads = decrypted.get("download", [])
    if downloads:
        text += "\n📥 **Direct MP4 Download Links:**\n"
        for dl in downloads:
            quality = dl.get('title', 'Unknown')
            text += f"• **{quality}p:**\n`{dl.get('download')}`\n"
            if dl.get('key'):
                text += f"  (Key: `{dl.get('key')}`)\n"
                
    text += (
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "⚠️ **IMPORTANT:** In order to stream or download, set the `Referer` header to:\n"
        "`https://player.akamai.net.in/`"
    )
    
    back_callback = f"ch_{course_id}_video_{subject_id}_{chapter_id}"
    mirror_callback = f"m_lec_{course_id}_{lecture_id}_{timestamp}_{subject_id}_{chapter_id}"
    txt_callback = f"txt_lec_{course_id}_{lecture_id}_{timestamp}_{subject_id}_{chapter_id}"
    buttons = [
        [Button.inline("📥 Mirror Video to Telegram", mirror_callback.encode())],
        [Button.inline("📄 Get TXT Link Sheet", txt_callback.encode())],
        [Button.inline("🔙 Back to Lectures", back_callback.encode())]
    ]
    
    await edit_or_respond(event, text, buttons)

async def show_pdf_options(event, course_id, pdf_id, subject_id, chapter_id):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    await edit_or_respond(event, "⏳ Loading PDF details...")
    
    payload = {
        "user_id": user_sess["user_id"],
        "id": course_id,
        "layer": "3",
        "topic_id": chapter_id
    }
    response = await call_api_async(client_api, "courses/exam/get_pdf_data", payload)
    if not response.get("status"):
        await edit_or_respond(event, "❌ Failed to load PDF details.", [[Button.inline("🔙 Back", f"ch_{course_id}_pdf_{subject_id}_{chapter_id}".encode())]])
        return
        
    lec_list = response.get("data", {}).get("list", [])
    pdf_item = None
    for lec in lec_list:
        if str(lec.get("id")) == str(pdf_id):
            pdf_item = lec
            break
            
    if not pdf_item:
        await edit_or_respond(event, "❌ PDF not found.", [[Button.inline("🔙 Back", f"ch_{course_id}_pdf_{subject_id}_{chapter_id}".encode())]])
        return
        
    title = pdf_item.get("title", "Unknown PDF")
    file_url = pdf_item.get("file_url")
    
    if not file_url:
        await edit_or_respond(event, f"❌ PDF file URL not found for `{title}`.", [[Button.inline("🔙 Back", f"ch_{course_id}_pdf_{subject_id}_{chapter_id}".encode())]])
        return
        
    text = (
        "📄 **Sanskriti IAS - PDF Details** 📄\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📝 **Title:** {title}\n"
        f"🆔 **PDF ID:** `{pdf_id}`\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "Choose an option below:"
    )
    
    buttons = [
        [
            Button.url("🔗 Open Link", file_url),
            Button.inline("📤 Upload to TG", f"updf_{course_id}_{pdf_id}_{subject_id}_{chapter_id}".encode())
        ],
        [
            Button.inline("🔙 Back to Files", f"ch_{course_id}_pdf_{subject_id}_{chapter_id}".encode())
        ]
    ]
    await edit_or_respond(event, text, buttons)

async def upload_pdf_callback(event, course_id, pdf_id, subject_id, chapter_id):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
    
    status_msg = await event.respond("⏳ Fetching PDF information...")
    
    payload = {
        "user_id": user_sess["user_id"],
        "id": course_id,
        "layer": "3",
        "topic_id": chapter_id
    }
    response = await call_api_async(client_api, "courses/exam/get_pdf_data", payload)
    if not response.get("status"):
        await status_msg.edit("❌ Failed to load PDF details.")
        return
        
    lec_list = response.get("data", {}).get("list", [])
    try:
        def get_safe_id(x):
            val = x.get("id") or 0
            try: return int(val)
            except: return 0
        lec_list = sorted(lec_list, key=get_safe_id)
    except Exception as sort_err:
        print(f"Error sorting lec_list in upload_pdf_callback: {sort_err}")
        
    pdf_item = None
    index_val = None
    for idx, lec in enumerate(lec_list, 1):
        if str(lec.get("id")) == str(pdf_id):
            pdf_item = lec
            index_val = idx
            break
            
    if not pdf_item:
        await status_msg.edit("❌ PDF not found.")
        return
        
    title = pdf_item.get("title", "Unknown PDF")
    file_url = pdf_item.get("file_url")
    
    if not file_url:
        await status_msg.edit(f"❌ PDF file URL not found for `{title}`.")
        return
        
    # Start the mirror process
    await mirror_pdf(file_url, title, event, course_id=course_id, pdf_id=pdf_id, subject_id=subject_id, chapter_id=chapter_id, progress_msg=status_msg, index=index_val)

# --- Conversational Menu Actions ---
async def start_login(event):
    sender_id = event.sender_id
    user_sess = get_user_session(sender_id)
    if not user_sess.get("mobile") or not user_sess.get("device_id"):
        await edit_or_respond(
            event,
            "❌ **Error:** Please configure your registered mobile number and device ID first, or use the **Guided Login Wizard**.\n\n"
            "• You can configure them using the buttons on the main menu.\n"
            "• Or simply click 'Guided Login Wizard' to login step-by-step.",
            [[Button.inline("🔙 Back to Main Menu", b"menu")]]
        )
        return
        
    USER_STATES[sender_id] = {"action": "AWAITING_PASS"}
    await edit_or_respond(
        event,
        "🔑 **Login to Sanskriti IAS**\n\n"
        "Please type and send your account password in the chat.\n"
        "To security-protect your password, the bot will delete your password message immediately.\n\n"
        "Type `/cancel` to abort.",
        [[Button.inline("❌ Cancel", b"menu")]]
    )

async def start_set_mobile(event):
    sender_id = event.sender_id
    USER_STATES[sender_id] = {"action": "AWAITING_MOBILE"}
    await edit_or_respond(
        event,
        "📞 **Configure Mobile Number**\n\n"
        "Please enter your Sanskriti IAS registered mobile number (e.g. `37904737549`):\n\n"
        "Type `/cancel` to abort.",
        [[Button.inline("❌ Cancel", b"menu")]]
    )

async def start_set_devid(event):
    sender_id = event.sender_id
    USER_STATES[sender_id] = {"action": "AWAITING_DEVID"}
    await edit_or_respond(
        event,
        "⚙️ **Configure Device ID**\n\n"
        "Please enter your Android/Web Device ID:\n\n"
        "Type `/cancel` to abort.",
        [[Button.inline("❌ Cancel", b"menu")]]
    )

async def start_set_admin(event):
    sender_id = event.sender_id
    USER_STATES[sender_id] = {"action": "AWAITING_ADMIN_ID"}
    await edit_or_respond(
        event,
        "⚙️ **Change Bot Admin ID**\n\n"
        "Please enter the Telegram User ID of the new admin (e.g. `987654321`):\n"
        "Once updated, ONLY that user will be able to control this bot.\n\n"
        "Type `/cancel` to abort.",
        [[Button.inline("❌ Cancel", b"menu")]]
    )

async def trigger_reset_otp(event):
    user_sess = get_user_session(event.sender_id)
    client_api = SanskritiAPI()
    payload = {"mobile": user_sess["mobile"], "otp": ""}
    
    await edit_or_respond(event, f"⏳ Requesting Password Reset OTP on `{user_sess['mobile']}`...")
    response = await call_api_async(client_api, "user/Mobile_auth/send_verification_otp_reset_password", payload)
    
    if response.get("status"):
        text = (
            f"✅ **OTP Sent successfully to {config['mobile']}!**\n\n"
            "If you have received the OTP, click the button below to verify and set a new password."
        )
        buttons = [
            [Button.inline("🔑 Enter OTP & Reset Password", b"menu_reset_verify_prompt")],
            [Button.inline("🔙 Back to Main Menu", b"menu")]
        ]
        await edit_or_respond(event, text, buttons)
    else:
        await edit_or_respond(
            event,
            f"❌ **OTP Request Failed:** {response.get('message')}",
            [[Button.inline("🔙 Back to Main Menu", b"menu")]]
        )

async def start_reset_verify(event):
    sender_id = event.sender_id
    USER_STATES[sender_id] = {"action": "AWAITING_RESET_OTP"}
    await edit_or_respond(
        event,
        "🔄 **Reset Password Process**\n\n"
        "**Step 1:** Please enter the OTP code received on your mobile:\n\n"
        "Type `/cancel` to abort.",
        [[Button.inline("❌ Cancel", b"menu")]]
    )

async def show_manage_users(event):
    config = load_config()
    allowed_list = config.get("allowed_users", [])
    
    text = (
        "👥 **Manage Allowed Users** 👥\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "These Telegram users are permitted to use this bot to browse courses and fetch stream links.\n\n"
        "**Currently Authorized Users:**\n"
    )
    for idx, uid in enumerate(allowed_list, 1):
        text += f"{idx}. `{uid}`\n"
    if not allowed_list:
        text += "_No additional users added._\n"
    text += "━━━━━━━━━━━━━━━━━━━━━━"
    
    buttons = [
        [Button.inline("➕ Add User ID", b"menu_add_user"), Button.inline("➖ Remove User ID", b"menu_remove_user")],
        [Button.inline("🔙 Back to Profile", b"menu_profile")]
    ]
    await edit_or_respond(event, text, buttons)

async def start_add_user(event):
    sender_id = event.sender_id
    USER_STATES[sender_id] = {"action": "AWAITING_ADD_USER_ID"}
    await edit_or_respond(
        event,
        "➕ **Add Allowed User**\n\n"
        "Please enter the Telegram User ID of the user you want to authorize (e.g. `987654321`):\n\n"
        "Type `/cancel` to abort.",
        [[Button.inline("❌ Cancel", b"menu_manage_users")]]
    )

async def start_remove_user(event):
    sender_id = event.sender_id
    USER_STATES[sender_id] = {"action": "AWAITING_REMOVE_USER_ID"}
    await edit_or_respond(
        event,
        "➖ **Remove Allowed User**\n\n"
        "Please enter the Telegram User ID of the user you want to deauthorize:\n\n"
        "Type `/cancel` to abort.",
        [[Button.inline("❌ Cancel", b"menu_manage_users")]]
    )

# --- Incoming Event Handlers ---
@client.on(events.CallbackQuery)
async def callback_handler(event):
    data = event.data.decode('utf-8', errors='ignore')
    config = load_config()
    
    # Access Control Security Check
    owner_id = config.get("tg_owner_id")
    allowed_list = config.get("allowed_users", [])
    if owner_id is not None:
        if event.sender_id != owner_id and event.sender_id not in allowed_list:
            await event.answer("❌ Unauthorized: Access denied.", alert=True)
            return

    try:
        if data == "menu":
            await show_main_menu(event)
        elif data == "menu_profile":
            if event.sender_id != owner_id:
                await event.answer("❌ Access Denied: Only Admin can access Profile.", alert=True)
                return
            await show_profile(event)
        elif data == "menu_courses":
            await show_courses(event)
        elif data == "menu_wizard_login":
            sender_id = event.sender_id
            USER_STATES[sender_id] = {"action": "AWAITING_WIZARD_DEVID"}
            await edit_or_respond(
                event,
                "🔑 **Step-by-Step Login Wizard**\n\n"
                "**Step 1:** Please enter your Android/Web Device ID:\n\n"
                "Type `/cancel` to abort.",
                [[Button.inline("❌ Cancel", b"menu")]]
            )
        elif data == "menu_set_mobile":
            await start_set_mobile(event)
        elif data == "menu_set_devid":
            await start_set_devid(event)
        elif data == "menu_set_admin":
            await start_set_admin(event)
        elif data == "menu_manage_users":
            await show_manage_users(event)
        elif data == "menu_add_user":
            await start_add_user(event)
        elif data == "menu_remove_user":
            await start_remove_user(event)
        elif data == "menu_login":
            await start_login(event)
        elif data == "menu_reset_otp":
            await trigger_reset_otp(event)
        elif data == "menu_reset_verify_prompt":
            await start_reset_verify(event)
        elif data == "menu_get_token":
            user_sess = get_user_session(event.sender_id)
            jwt = user_sess.get("jwt")
            if jwt:
                text = (
                    "🎫 **YOUR SANSKRITI JWT TOKEN** 🎫\n"
                    "━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"`{jwt}`\n"
                    "━━━━━━━━━━━━━━━━━━━━━━\n"
                    "Tap on the token above to copy it."
                )
            else:
                text = "❌ **Error:** You are not logged in yet. Please login first."
            await edit_or_respond(event, text, [[Button.inline("🔙 Back to Main Menu", b"menu")]])
        elif data == "menu_login_token":
            sender_id = event.sender_id
            USER_STATES[sender_id] = {"action": "AWAITING_JWT_TOKEN"}
            await edit_or_respond(
                event,
                "📥 **Login with JWT Token**\n\n"
                "Please copy and paste your Sanskriti IAS JWT token here:\n\n"
                "⚠️ **Note:** Sanskriti IAS accounts only support **one active session**. If you log in using mobile number/password on another bot, this token will be logged out by the server. To run multiple bots on the same account, copy and use the **same token and device ID** on both bots!\n\n"
                "Type `/cancel` to abort.",
                [[Button.inline("❌ Cancel", b"menu")]]
            )
        elif data.startswith("pdf_"):
            parts = data.split("_")
            # pdf_{course_id}_{pdf_id}_{subject_id}_{chapter_id}
            await show_pdf_options(event, parts[1], parts[2], parts[3], parts[4])
        elif data.startswith("updf_"):
            parts = data.split("_")
            # updf_{course_id}_{pdf_id}_{subject_id}_{chapter_id}
            await upload_pdf_callback(event, parts[1], parts[2], parts[3], parts[4])
        elif data.startswith("cancel_mirror_"):
            target_user_id = int(data.split("_")[2])
            if target_user_id in ACTIVE_MIRRORS:
                ACTIVE_MIRRORS[target_user_id]["cancelled"] = True
                proc = ACTIVE_MIRRORS[target_user_id]["process"]
                if proc:
                    try:
                        proc.terminate()
                    except:
                        pass
                await event.answer("⚠️ Mirroring cancelled.", alert=True)
            else:
                await event.answer("❌ No active mirroring found to cancel.", alert=True)
        elif data.startswith("c_"):
            course_id = data.split("_")[1]
            await show_course_options(event, course_id)
        elif data.startswith("tile_"):
            parts = data.split("_")
            # tile_{course_id}_{tile_type}_{tile_id}
            await show_subjects(event, parts[1], parts[2], parts[3])
        elif data.startswith("t_"):
            parts = data.split("_")
            await show_subjects(event, parts[1], parts[2])
        elif data.startswith("s_"):
            parts = data.split("_")
            await show_chapters(event, parts[1], parts[2], parts[3])
        elif data.startswith("ch_"):
            parts = data.split("_")
            await show_lectures(event, parts[1], parts[2], parts[3], parts[4])
        elif data.startswith("lec_"):
            parts = data.split("_")
            # lec_{course_id}_{lecture_id}_{timestamp}_{sub_id}_{chap_id}
            await decrypt_lecture_details(event, parts[1], parts[2], parts[3], parts[4], parts[5])
        elif data.startswith("m_c_"):
            parts = data.split("_")
            course_id = parts[2]
            buttons = [
                [Button.inline("🎥 Mirror Course (Download)", f"sel_c_{course_id}_mirror".encode())],
                [Button.inline("📄 Get Links (.txt sheet)", f"sel_c_{course_id}_txt".encode())],
                [Button.inline("❌ Cancel", b"menu")]
            ]
            await edit_or_respond(
                event,
                "📥 **Select Action for Course**\n━━━━━━━━━━━━━━━━━━━━━━\n"
                "Please choose what you want to do with the course contents:",
                buttons
            )
            await event.answer()
        elif data.startswith("sel_c_"):
            parts = data.split("_")
            course_id, mode = parts[2], parts[3]
            status_msg = await event.respond(f"🍿 **Starting Course processing in background...** (Mode: {mode.upper()})")
            asyncio.create_task(mirror_c_bg(course_id, event, action_type=mode, status_msg=status_msg))
            await event.answer()
            return
        elif data.startswith("m_s_"):
            parts = data.split("_")
            if len(parts) == 4:
                course_id, tile_type = parts[2], parts[3]
                buttons = [
                    [Button.inline("🎥 Mirror All Subjects", f"sel_tile_{course_id}_{tile_type}_mirror".encode())],
                    [Button.inline("📄 Get Links (.txt sheet)", f"sel_tile_{course_id}_{tile_type}_txt".encode())],
                    [Button.inline("❌ Cancel", b"menu")]
                ]
                await edit_or_respond(
                    event,
                    "📥 **Select Action for Subject List**\n━━━━━━━━━━━━━━━━━━━━━━\n"
                    "Please choose what you want to do:",
                    buttons
                )
                await event.answer()
            elif len(parts) == 5:
                course_id, tile_type, subject_id = parts[2], parts[3], parts[4]
                buttons = [
                    [Button.inline("🎥 Mirror Subject", f"sel_s_{course_id}_{tile_type}_{subject_id}_mirror".encode())],
                    [Button.inline("📄 Get Links (.txt sheet)", f"sel_s_{course_id}_{tile_type}_{subject_id}_txt".encode())],
                    [Button.inline("❌ Cancel", b"menu")]
                ]
                await edit_or_respond(
                    event,
                    "📥 **Select Action for Subject**\n━━━━━━━━━━━━━━━━━━━━━━\n"
                    "Please choose what you want to do:",
                    buttons
                )
                await event.answer()
        elif data.startswith("sel_tile_"):
            parts = data.split("_")
            course_id, tile_type, mode = parts[2], parts[3], parts[4]
            status_msg = await event.respond(f"🍿 **Starting Subject Mirroring in background...** (Mode: {mode.upper()})")
            asyncio.create_task(mirror_tile_type_bg(course_id, tile_type, event, range_input="all", action_type=mode, status_msg=status_msg))
            await event.answer()
            return
        elif data.startswith("sel_s_"):
            parts = data.split("_")
            course_id, tile_type, subject_id, mode = parts[2], parts[3], parts[4], parts[5]
            status_msg = await event.respond(f"🍿 **Starting Subject Chapters Mirroring in background...** (Mode: {mode.upper()})")
            asyncio.create_task(mirror_s_bg(course_id, tile_type, subject_id, event, range_input="all", action_type=mode, status_msg=status_msg))
            await event.answer()
            return
        elif data.startswith("m_ch_"):
            parts = data.split("_")
            course_id, tile_type, subject_id, chapter_id = parts[2], parts[3], parts[4], parts[5]
            buttons = [
                [Button.inline("🎥 Mirror Chapter", f"sel_ch_{course_id}_{tile_type}_{subject_id}_{chapter_id}_mirror".encode())],
                [Button.inline("📄 Get Links (.txt sheet)", f"sel_ch_{course_id}_{tile_type}_{subject_id}_{chapter_id}_txt".encode())],
                [Button.inline("❌ Cancel", b"menu")]
            ]
            await edit_or_respond(
                event,
                "📥 **Select Action for Chapter**\n━━━━━━━━━━━━━━━━━━━━━━\n"
                "Please choose what you want to do with the chapter lectures:",
                buttons
            )
            await event.answer()
        elif data.startswith("sel_ch_"):
            parts = data.split("_")
            course_id, tile_type, subject_id, chapter_id, mode = parts[2], parts[3], parts[4], parts[5], parts[6]
            status_msg = await event.respond(f"🍿 **Starting Chapter Mirroring in background...** (Mode: {mode.upper()})")
            asyncio.create_task(mirror_ch_bg(course_id, tile_type, subject_id, chapter_id, event, range_input="all", action_type=mode, status_msg=status_msg))
            await event.answer()
            return
        elif data.startswith("txt_course_"):
            parts = data.split("_")
            course_id, tile_type = parts[2], parts[3]
            status_msg = await event.respond("⏳ **Initializing link extraction for entire batch...**")
            asyncio.create_task(mirror_course_txt_bg(course_id, tile_type, event, status_msg=status_msg))
            await event.answer()
            return
        elif data.startswith("m_lec_"):
            parts = data.split("_")
            course_id, lecture_id, timestamp, subject_id, chapter_id = parts[2], parts[3], parts[4], parts[5], parts[6]
            status_msg = await event.respond("🍿 **Starting Single Video Mirroring in background...**")
            asyncio.create_task(mirror_lec_bg(course_id, lecture_id, timestamp, subject_id, chapter_id, event, action_type="mirror", status_msg=status_msg))
            await event.answer()
            return
        elif data.startswith("txt_lec_"):
            parts = data.split("_")
            course_id, lecture_id, timestamp, subject_id, chapter_id = parts[2], parts[3], parts[4], parts[5], parts[6]
            sender_id = event.sender_id
            user_sess = get_user_session(sender_id)
            client_api = SanskritiAPI(jwt_token=user_sess["jwt"], user_id=user_sess["user_id"])
            await event.answer("⏳ Resolving lecture info...", alert=False)
            payload = {
                "user_id": user_sess["user_id"],
                "id": course_id,
                "layer": "3",
                "topic_id": chapter_id
            }
            res = await call_api_async(client_api, "courses/exam/get_video_data", payload)
            title = "Lecture"
            target_lec = None
            if res.get("status"):
                for item in res.get("data", {}).get("list", []):
                    if str(item.get("id")) == str(lecture_id):
                        target_lec = item
                        title = item.get("title", "Lecture")
                        break
            if not target_lec:
                target_lec = {
                    "id": lecture_id,
                    "title": title,
                    "token": f"{lecture_id}_0_{timestamp}"
                }
            await generate_and_send_txt([target_lec], course_id, "video", event, title, chapter_id=chapter_id)
            return
    except Exception as e:
        import traceback
        traceback.print_exc()
        await event.respond(f"⚠️ **Error:** {str(e)}")

@client.on(events.NewMessage)
async def message_handler(event):
    config = load_config()
    sender_id = event.sender_id
    text = event.text.strip()
    
    # Auto-initialize Owner Lock on first interact
    if config.get("tg_owner_id") is None:
        config["tg_owner_id"] = 1820180727
        save_config(config)
        
    owner_id = config.get("tg_owner_id")
    allowed_list = config.get("allowed_users", [])
    
    # Security check: must be owner or allowed
    if sender_id != owner_id and sender_id not in allowed_list:
        return # Ignore silent

    if text.startswith("/live") or "T_" in text:
        if text.strip() == "/live":
            await event.respond("ℹ️ **Usage:** Send `/live <live_stream_link_or_stream_id>`\nExample: `/live https://liveclasses.cloud-front.in/live/T_1720800000.m3u8` or `/live T_1720800000`\n\nAlternatively, you can just paste any message containing the stream ID (e.g. `T_1720800000`).")
            return
            
        stream_id = extract_stream_id(text)
        if not stream_id:
            await event.respond("❌ **Could not extract stream ID.** Make sure your link or ID contains `T_` followed by digits (e.g. `T_1720800000`).")
            return
            
        status_msg = await event.respond(f"⏳ **Initializing live stream search for `{stream_id}`...**")
        asyncio.create_task(search_live_stream_across_courses(sender_id, stream_id, event, status_msg))
        return

    if text == "/start":
        # Clear active state
        USER_STATES.pop(sender_id, None)
        await show_main_menu(event)
        return
        
    if text.isdigit() and len(text) < 6 and sender_id not in USER_STATES:
        # Clear active state
        USER_STATES.pop(sender_id, None)
        await show_course_options(event, text)
        return
        
    if text == "/login" or text.lower() == "login":
        USER_STATES[sender_id] = {"action": "AWAITING_WIZARD_DEVID"}
        await event.respond(
            "🔑 **Step-by-Step Login Wizard**\n\n"
            "**Step 1:** Please enter your Android/Web Device ID:\n\n"
            "Type `/cancel` to abort."
        )
        return

    if text == "/logout" or text.lower() == "logout":
        USER_STATES.pop(sender_id, None)
        user_sess = get_user_session(sender_id)
        user_sess["jwt"] = ""
        user_sess["user_id"] = ""
        user_sess["user_name"] = ""
        save_user_session(sender_id, user_sess)
        await event.respond("🔒 **Logged out successfully!** Your active session has been cleared.")
        await show_main_menu(event)
        return

    if text == "/batch" or text.lower() == "batch" or text.lower() == "batches":
        USER_STATES.pop(sender_id, None)
        await show_courses(event)
        return

    if text == "/set" or text.lower() == "set":
        if sender_id != owner_id:
            await event.respond("❌ Access Denied: Only Admin can access configuration.")
            return
        USER_STATES.pop(sender_id, None)
        await show_profile(event)
        return

    if text == "/channel" or text.lower() == "channel":
        user_sess = get_user_session(sender_id)
        current_chan = user_sess.get("upload_channel_id") or "None (uploads to current chat)"
        USER_STATES[sender_id] = {"action": "AWAITING_CHANNEL_ID"}
        await event.respond(
            f"📢 **Configure Target Upload Channel**\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"• **Current upload target:** `{current_chan}`\n\n"
            f"Please enter the Telegram Channel ID (e.g. `-100123456789`) where you want the bot to upload files.\n\n"
            f"⚠️ **IMPORTANT:** You must add this bot as an **Administrator** in that channel with post permissions!\n\n"
            f"• Send `0` to reset target (upload directly to chat).\n"
            f"• Type `/cancel` to abort.",
            buttons=[[Button.inline("❌ Cancel", b"menu")]]
        )
        return
        
    if sender_id in USER_STATES:
        state_info = USER_STATES[sender_id]
        action = state_info.get("action")
        
        if text.lower() == "/cancel":
            USER_STATES.pop(sender_id, None)
            await event.respond("❌ Action cancelled.")
            await show_main_menu(event)
            return
            
        if action == "AWAITING_CHANNEL_ID":
            USER_STATES.pop(sender_id, None)
            try:
                val = int(text)
                user_sess = get_user_session(sender_id)
                if val == 0:
                    user_sess["upload_channel_id"] = ""
                    save_user_session(sender_id, user_sess)
                    await event.respond("✅ **Upload target reset!** The bot will now upload to the chat where the mirror command is clicked.")
                else:
                    user_sess["upload_channel_id"] = val
                    save_user_session(sender_id, user_sess)
                    await event.respond(f"✅ **Upload target set!** Target Channel ID: `{val}`.\nMake sure the bot is an admin in that channel.")
            except ValueError:
                await event.respond("❌ **Error:** Please enter a valid numerical Telegram Channel ID (usually starts with `-100`).")
            return

        elif action == "AWAITING_MIRROR_RANGE":
            USER_STATES.pop(sender_id, None)
            action_type = "mirror"
            clean_text = text.strip().lower()
            if "txt" in clean_text or "link" in clean_text:
                action_type = "txt"
                
            range_input = clean_text.replace("txt", "").replace("link", "").strip()
            if not range_input:
                range_input = "all"
                
            target_type = state_info.get("type")
            parts = state_info.get("args")
            
            if target_type == "c":
                status_msg = await event.respond(f"🍿 **Starting Course processing in background...** (Mode: {action_type.upper()})")
                asyncio.create_task(mirror_c_bg(parts[2], event, action_type=action_type, status_msg=status_msg))
            elif target_type == "tile_type":
                status_msg = await event.respond(f"🍿 **Starting Subject Mirroring in background...** (Range: {range_input}, Mode: {action_type.upper()})")
                asyncio.create_task(mirror_tile_type_bg(parts[2], parts[3], event, range_input=range_input, action_type=action_type, status_msg=status_msg))
            elif target_type == "s":
                status_msg = await event.respond(f"🍿 **Starting Subject Chapters Mirroring in background...** (Range: {range_input}, Mode: {action_type.upper()})")
                asyncio.create_task(mirror_s_bg(parts[2], parts[3], parts[4], event, range_input=range_input, action_type=action_type, status_msg=status_msg))
            elif target_type == "ch":
                status_msg = await event.respond(f"🍿 **Starting Chapter Mirroring in background...** (Range: {range_input}, Mode: {action_type.upper()})")
                asyncio.create_task(mirror_ch_bg(parts[2], parts[3], parts[4], parts[5], event, range_input=range_input, action_type=action_type, status_msg=status_msg))
            elif target_type == "lec":
                status_msg = await event.respond(f"🍿 **Starting Single Video Mirroring in background...** (Mode: {action_type.upper()})")
                asyncio.create_task(mirror_lec_bg(parts[2], parts[3], parts[4], parts[5], parts[6], event, action_type=action_type, status_msg=status_msg))
            return

        elif action == "AWAITING_PASS":
            USER_STATES.pop(sender_id, None)
            # Delete message containing password
            try:
                await event.delete()
            except Exception:
                pass
                
            status_msg = await event.respond("⏳ Authenticating with Sanskriti IAS...")
            client_api = SanskritiAPI()
            user_sess = get_user_session(sender_id)
            payload = {
                "c_code": "+91",
                "mobile": user_sess["mobile"],
                "password": text,
                "is_social": "0",
                "social_type": "0",
                "social_tokken": "0",
                "device_type": "1",  # Android type login to enforce device ID lock
                "location": "",
                "device_id": user_sess["device_id"],
                "device_tokken": "",
                "appversion": "38"
            }
            
            response = await call_api_async(client_api, "user/registration/login_authentication_new", payload)
            if response.get("status"):
                data = response.get("data", {})
                jwt = data.get("jwt")
                user_data = data.get("user_data", {})
                user_id = user_data.get("id")
                user_name = user_data.get("name")
                
                user_sess["jwt"] = jwt
                user_sess["user_id"] = user_id
                user_sess["user_name"] = user_name
                save_user_session(sender_id, user_sess)
                
                await status_msg.edit(f"✅ **Authentication Successful!**\nWelcome, **{user_name}** (User ID: {user_id})")
            else:
                print(f"Login Failure Response (AWAITING_PASS): {response}")
                await status_msg.edit(f"❌ **Login Failed:** {response.get('message')}")
                
            await show_main_menu(event)
            
        elif action == "AWAITING_JWT_TOKEN":
            USER_STATES.pop(sender_id, None)
            jwt_token = text.strip()
            
            # Parse details from token
            user_id, user_name, mobile = parse_jwt_details(jwt_token)
            
            if not user_id:
                if "." in jwt_token and len(jwt_token) > 50:
                    await event.respond("❌ **Invalid Token:** Could not parse a valid User ID from the token payload. Make sure it is a valid Sanskriti IAS JWT token.")
                    await show_main_menu(event)
                    return
                else:
                    await event.respond("❌ **Invalid Format:** Please enter a valid JWT token.")
                    await show_main_menu(event)
                    return
            
            user_sess = get_user_session(sender_id)
            user_sess["jwt"] = jwt_token
            user_sess["user_id"] = user_id
            if user_name:
                user_sess["user_name"] = user_name
            if mobile:
                user_sess["mobile"] = mobile
                
            save_user_session(sender_id, user_sess)
            
            await event.respond(
                f"✅ **Token Login Successful!**\n"
                f"• **User:** `{user_sess.get('user_name') or 'N/A'}`\n"
                f"• **User ID:** `{user_id}`\n"
                f"• **Mobile:** `{user_sess.get('mobile') or 'N/A'}`"
            )
            await show_main_menu(event)
            
        elif action == "AWAITING_MOBILE":
            USER_STATES.pop(sender_id, None)
            user_sess = get_user_session(sender_id)
            user_sess["mobile"] = text
            save_user_session(sender_id, user_sess)
            await event.respond(f"✅ Mobile updated to: `{text}`")
            await show_main_menu(event)
            
        elif action == "AWAITING_DEVID":
            USER_STATES.pop(sender_id, None)
            user_sess = get_user_session(sender_id)
            user_sess["device_id"] = text
            save_user_session(sender_id, user_sess)
            await event.respond(f"✅ Device ID updated to: `{text}`")
            await show_main_menu(event)
            
        elif action == "AWAITING_WIZARD_DEVID":
            user_sess = get_user_session(sender_id)
            user_sess["device_id"] = text
            save_user_session(sender_id, user_sess)
            state_info["action"] = "AWAITING_WIZARD_MOBILE"
            await event.respond(
                "⚙️ Device ID saved.\n\n"
                "**Step 2:** Now enter your Sanskriti IAS registered mobile number (e.g. `37904737549`):"
            )
            
        elif action == "AWAITING_WIZARD_MOBILE":
            user_sess = get_user_session(sender_id)
            user_sess["mobile"] = text
            save_user_session(sender_id, user_sess)
            state_info["action"] = "AWAITING_WIZARD_PASS"
            await event.respond(
                "📞 Mobile number saved.\n\n"
                "**Step 3:** Now enter your password. (This message will be deleted for security):"
            )
            
        elif action == "AWAITING_WIZARD_PASS":
            USER_STATES.pop(sender_id, None)
            try:
                await event.delete()
            except Exception:
                pass
                
            status_msg = await event.respond("⏳ Authenticating with Sanskriti IAS...")
            client_api = SanskritiAPI()
            user_sess = get_user_session(sender_id)
            payload = {
                "c_code": "+91",
                "mobile": user_sess["mobile"],
                "password": text,
                "is_social": "0",
                "social_type": "0",
                "social_tokken": "0",
                "device_type": "1",  # Android type login to enforce device ID lock
                "location": "",
                "device_id": user_sess["device_id"],
                "device_tokken": "",
                "appversion": "38"
            }
            
            response = await call_api_async(client_api, "user/registration/login_authentication_new", payload)
            if response.get("status"):
                data = response.get("data", {})
                jwt = data.get("jwt")
                user_data = data.get("user_data", {})
                user_id = user_data.get("id")
                user_name = user_data.get("name")
                
                user_sess["jwt"] = jwt
                user_sess["user_id"] = user_id
                user_sess["user_name"] = user_name
                save_user_session(sender_id, user_sess)
                
                await status_msg.edit(f"✅ **Authentication Successful!**\nWelcome, **{user_name}** (User ID: {user_id})")
            else:
                print(f"Login Failure Response (AWAITING_WIZARD_PASS): {response}")
                await status_msg.edit(f"❌ **Login Failed:** {response.get('message')}")
                
            await show_main_menu(event)
            
        elif action == "AWAITING_ADMIN_ID":
            USER_STATES.pop(sender_id, None)
            try:
                new_admin_id = int(text)
                config["tg_owner_id"] = new_admin_id
                save_config(config)
                await event.respond(f"✅ **Admin Lock Updated!**\nNew Owner ID: `{new_admin_id}`.\nYou will no longer have access unless you are using that Telegram account.")
            except ValueError:
                await event.respond("❌ **Error:** Please enter a valid numerical Telegram User ID.")
            await show_main_menu(event)
            
        elif action == "AWAITING_ADD_USER_ID":
            USER_STATES.pop(sender_id, None)
            try:
                new_uid = int(text)
                allowed_list = config.get("allowed_users", [])
                if new_uid not in allowed_list:
                    allowed_list.append(new_uid)
                    config["allowed_users"] = allowed_list
                    save_config(config)
                    await event.respond(f"✅ **User Added!**\nTelegram ID `{new_uid}` is now authorized to use this bot.")
                else:
                    await event.respond(f"ℹ️ User ID `{new_uid}` is already authorized.")
            except ValueError:
                await event.respond("❌ **Error:** Please enter a valid numerical Telegram User ID.")
            await show_manage_users(event)
            
        elif action == "AWAITING_REMOVE_USER_ID":
            USER_STATES.pop(sender_id, None)
            try:
                rem_uid = int(text)
                allowed_list = config.get("allowed_users", [])
                if rem_uid in allowed_list:
                    allowed_list.remove(rem_uid)
                    config["allowed_users"] = allowed_list
                    save_config(config)
                    await event.respond(f"✅ **User Removed!**\nTelegram ID `{rem_uid}` has been deauthorized.")
                else:
                    await event.respond(f"❌ **Error:** User ID `{rem_uid}` is not in the allowed list.")
            except ValueError:
                await event.respond("❌ **Error:** Please enter a valid numerical Telegram User ID.")
            await show_manage_users(event)
            
        elif action == "AWAITING_RESET_OTP":
            # OTP received, now ask for password
            state_info["otp"] = text
            state_info["action"] = "AWAITING_RESET_PASS"
            await event.respond("🔑 **Step 2:** Now enter the new password you want to set:")
            
        elif action == "AWAITING_RESET_PASS":
            otp = state_info.get("otp")
            new_password = text
            USER_STATES.pop(sender_id, None)
            
            # Delete password message
            try:
                await event.delete()
            except Exception:
                pass
                
            status_msg = await event.respond("⏳ Updating password via OTP...")
            client_api = SanskritiAPI()
            reset_payload = {
                "c_code": "+91",
                "otp": otp,
                "mobile": config["mobile"],
                "password": new_password
            }
            
            reset_response = await call_api_async(client_api, "user/registration/update_password_via_otp", reset_payload)
            if reset_response.get("status"):
                await status_msg.edit(f"✅ **Success!** Password has been updated to: `{new_password}`\nNow you can log in using this password.")
            else:
                await status_msg.edit(f"❌ **Failed to reset password:** {reset_response.get('message')}")
                
            await show_main_menu(event)

# --- Start the Daemon ---
async def keep_alive_ping():
    space_id = os.environ.get("SPACE_ID")
    if not space_id:
        return
    parts = space_id.split("/")
    if len(parts) != 2:
        return
    author, name = parts[0].lower().replace("_", "-"), parts[1].lower().replace("_", "-")
    url = f"https://{author}-{name}.hf.space/"
    print(f"Keep-alive target URL: {url}")
    
    import aiohttp
    while True:
        await asyncio.sleep(600)  # Ping every 10 minutes
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=10) as response:
                    print(f"Sent self keep-alive ping to Hugging Face Space. Status: {response.status}")
        except Exception as e:
            print(f"Keep-alive self ping failed: {e}")

async def main():
    # Start web health check server for Hugging Face Spaces
    try:
        from aiohttp import web
        async def handle_health_check(request):
            return web.Response(text="Sanskriti Telegram Bot is running successfully!")
            
        app = web.Application()
        app.router.add_get('/', handle_health_check)
        runner = web.AppRunner(app)
        await runner.setup()
        port = int(os.environ.get("PORT", 7860))
        site = web.TCPSite(runner, '0.0.0.0', port)
        await site.start()
        print(f"Health check web server started on port {port}")
    except Exception as e:
        print(f"Failed to start health check web server: {e}")

    # Start the self keep-alive ping background task
    asyncio.create_task(keep_alive_ping())

    print("Initializing Telegram Bot client...")
    await client.start(bot_token=BOT_TOKEN)
    
    # Set bot commands list dynamically
    print("Setting bot commands list...")
    try:
        from telethon.tl.functions.bots import SetBotCommandsRequest
        from telethon.tl.types import BotCommand, BotCommandScopeDefault
        await client(SetBotCommandsRequest(
            scope=BotCommandScopeDefault(),
            lang_code='',
            commands=[
                BotCommand(command='start', description='Start Bot / Main Menu'),
                BotCommand(command='login', description='Log in to Sanskriti IAS'),
                BotCommand(command='logout', description='Log out / Clear session'),
                BotCommand(command='batch', description='List purchased courses'),
                BotCommand(command='live', description='Extract links from live URL or stream ID'),
                BotCommand(command='set', description='Configure mobile/device details'),
                BotCommand(command='channel', description='Set target upload channel ID'),
            ]
        ))
        print("Bot commands list set successfully!")
    except Exception as e:
        print(f"Failed to set bot commands: {e}")

    print("Sanskriti Telegram Bot is running successfully!")
    await client.run_until_disconnected()

if __name__ == '__main__':
    try:
        client.loop.run_until_complete(main())
    except KeyboardInterrupt:
        print("\nBot stopped by user.")
