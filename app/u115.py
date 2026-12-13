"""
115 开放平台客户端（只做本工具需要的事）

扫码授权流程（PKCE 设备码，官方开放平台）：
  1) POST passportapi.115.com/open/authDeviceCode   拿到 uid/time/sign 和二维码内容
  2) 手机 115 App 扫码并确认
  3) GET  qrcodeapi.115.com/get/status/             轮询状态，status==2 表示已确认
  4) POST passportapi.115.com/open/deviceCodeToToken 换 access_token / refresh_token
之后所有接口都带 Authorization: Bearer access_token，快过期时用 refresh_token 续期。
"""
import base64
import json
import hashlib
import secrets
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

from .config import load_token, save_token, get_settings
from .logger import get_logger
from .oss import OssError, OssMultipart

API_BASE = "https://proapi.115.com"
PASSPORT = "https://passportapi.115.com"
QRCODE_API = "https://qrcodeapi.115.com"

_UA = "W115Rapid/1.0"
logger = get_logger()


class U115Error(Exception):
    pass


class U115RiskError(U115Error):
    """115 触发风控（429 限流 / 405 操作频繁）：需要冷却，不是普通失败"""
    pass


class U115Client:
    def __init__(self):
        self._local = threading.local()
        self._token_lock = threading.Lock()
        self._qr_lock = threading.Lock()
        self._qr_state: Dict[str, Any] = {}
        self._token: Dict[str, Any] = load_token()

    @staticmethod
    def _parse_json(resp, context: str) -> Dict[str, Any]:
        try:
            data = resp.json()
        except Exception as err:
            raise U115Error(
                f"{context}返回非 JSON 数据（HTTP {getattr(resp, 'status_code', '?')}）"
            ) from err
        if not isinstance(data, dict):
            raise U115Error(f"{context}返回数据格式异常")
        return data

    def _get_session(self) -> requests.Session:
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            sess.headers.update(
                {
                    "User-Agent": _UA,
                    "Accept": "application/json",
                    "Content-Type": "application/x-www-form-urlencoded",
                }
            )
            self._local.session = sess
        return sess

    # ---------------------------------------------------------------- 授权状态

    def token_info(self) -> Dict[str, Any]:
        with self._token_lock:
            return dict(self._token or {})

    def is_authorized(self) -> bool:
        with self._token_lock:
            return bool((self._token or {}).get("refresh_token"))

    def logout(self) -> None:
        with self._token_lock:
            self._token = {}
            save_token({})

    def access_token(self, force_refresh: bool = False) -> Optional[str]:
        """
        取 access_token，快过期或显式要求时自动刷新
        """
        with self._token_lock:
            token = self._token or {}
            refresh_token = token.get("refresh_token")
            if not refresh_token:
                return None
            expires_in = int(token.get("expires_in") or 0)
            refresh_time = int(token.get("refresh_time") or 0)
            # 提前 5 分钟续期；或者收到 401/token 过期错误码时强制刷新
            if force_refresh or (expires_in and refresh_time + expires_in - 300 < int(time.time())):
                new_token = self._refresh(refresh_token)
                if not isinstance(new_token, dict) or not new_token.get("access_token"):
                    return None
                token = {**token, **new_token, "refresh_time": int(time.time())}
                self._token = token
                save_token(token)
            return token.get("access_token")

    def _refresh(self, refresh_token: str) -> Optional[Dict[str, Any]]:
        try:
            resp = requests.post(
                f"{PASSPORT}/open/refreshToken",
                data={"refresh_token": refresh_token},
                timeout=20,
                headers={"User-Agent": _UA},
            )
            data = resp.json()
        except Exception as err:
            logger.warning(f"[115] 刷新 token 异常：{err}")
            return None
        if data.get("code") != 0:
            logger.warning(f"[115] 刷新 token 失败：{data.get('message')}")
            return None
        return data.get("data")

    # ---------------------------------------------------------------- 扫码登录

    def qr_create(self) -> Dict[str, Any]:
        """
        生成扫码用的设备码
        """
        client_id = str(get_settings().get("u115_client_id") or "100197847")
        verifier = secrets.token_urlsafe(96)[:128]
        challenge = base64.b64encode(
            hashlib.sha256(verifier.encode("utf-8")).digest()
        ).decode("utf-8")
        resp = requests.post(
            f"{PASSPORT}/open/authDeviceCode",
            data={
                "client_id": client_id,
                "code_challenge": challenge,
                "code_challenge_method": "sha256",
            },
            timeout=20,
            headers={"User-Agent": _UA},
        )
        data = self._parse_json(resp, "115 获取二维码")
        if data.get("code") != 0:
            raise U115Error(data.get("message") or "获取二维码失败")
        payload = data.get("data") or {}
        with self._qr_lock:
            self._qr_state = {
                "uid": payload.get("uid"),
                "time": payload.get("time"),
                "sign": payload.get("sign"),
                "code_verifier": verifier,
                "created": time.time(),
            }
        return {"qrcode": payload.get("qrcode"), "uid": payload.get("uid")}

    def qr_status(self) -> Dict[str, Any]:
        """
        查询扫码状态：0=待扫码 1=已扫码待确认 2=已确认 其余=过期/取消
        """
        with self._qr_lock:
            state = dict(self._qr_state or {})
        if not state.get("uid"):
            raise U115Error("请先获取二维码")
        try:
            resp = requests.get(
                f"{QRCODE_API}/get/status/",
                params={
                    "uid": state["uid"],
                    "time": state["time"],
                    "sign": state["sign"],
                    "_": int(time.time() * 1000),
                },
                # 这个接口是长轮询：没变化就一直挂着，所以超时当"还没扫"
                timeout=(5, 25),
                headers={"User-Agent": _UA},
            )
        except requests.exceptions.Timeout:
            return {"status": 0, "msg": "等待扫码…"}
        except Exception as err:
            raise U115Error(f"查询扫码状态失败：{err}")
        data = self._parse_json(resp, "115 查询扫码状态")
        if data.get("code") != 0 or not data.get("data"):
            raise U115Error(data.get("message") or "查询状态失败")
        status = int(data["data"].get("status") or 0)
        msg = data["data"].get("msg") or ""
        if status == 2:
            token = self._device_code_to_token(state)
            with self._token_lock:
                self._token = {**token, "refresh_time": int(time.time())}
                save_token(self._token)
            with self._qr_lock:
                self._qr_state = {}
            return {"status": 2, "msg": "授权成功"}
        return {"status": status, "msg": msg}

    def _device_code_to_token(self, state: Dict[str, Any]) -> Dict[str, Any]:
        resp = requests.post(
            f"{PASSPORT}/open/deviceCodeToToken",
            data={"uid": state["uid"], "code_verifier": state["code_verifier"]},
            timeout=20,
            headers={"User-Agent": _UA},
        )
        data = self._parse_json(resp, "115 换取 token")
        if data.get("code") != 0:
            raise U115Error(data.get("message") or "换取 token 失败")
        return data.get("data") or {}

    # ---------------------------------------------------------------- 接口封装

    def request(
        self,
        method: str,
        endpoint: str,
        *,
        params: Optional[dict] = None,
        data: Optional[dict] = None,
        accepted_codes: Tuple[int, ...] = (0, 20004),
        timeout: int = 30,
    ) -> Optional[Dict[str, Any]]:
        for attempt in range(2):
            access = self.access_token(force_refresh=(attempt > 0))
            if not access:
                raise U115Error("115 未授权，请先在网页里扫码登录")
            resp = self._get_session().request(
                method,
                f"{API_BASE}{endpoint}",
                params=params,
                data=data,
                headers={"Authorization": f"Bearer {access}"},
                timeout=timeout,
            )
            if resp.status_code == 401 and attempt == 0:
                continue
            if resp.status_code == 429:
                raise U115RiskError("115 接口限流（429），触发风控")
            if resp.status_code == 405:
                raise U115RiskError("115 返回 405（操作频繁/风控），需要暂停")
            try:
                resp.raise_for_status()
            except Exception as err:
                if 400 <= getattr(resp, "status_code", 0) < 500:
                    raise U115Error(f"115 接口返回 HTTP {resp.status_code}：{err}")
                raise
            payload = self._parse_json(resp, f"115 接口 {endpoint}")
            code = payload.get("code")
            if code in (40140125, 40140126) and attempt == 0:
                continue
            if code not in accepted_codes:
                # 业务码里的风控（405 / 429 / 常见"操作频繁"文案）
                message = str(payload.get("message") or "")
                if str(code) in ("405", "429") or "频繁" in message or "上限" in message:
                    raise U115RiskError(f"115 风控（code={code}）：{message}")
                raise U115Error(message or f"接口 {endpoint} 返回异常")
            return payload
        raise U115Error(f"接口 {endpoint} 授权刷新失败")

    # ---------------------------------------------------------------- 目录

    def list_dir(self, cid: str) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        offset = 0
        while True:
            payload = self.request(
                "GET",
                "/open/ufile/files",
                params={
                    "cid": int(cid or 0),
                    "limit": 1000,
                    "offset": offset,
                    "cur": "true",
                    "show_dir": 1,
                },
            )
            chunk = (payload or {}).get("data") or []
            if not isinstance(chunk, list):
                break
            items.extend(chunk)
            if len(chunk) < 1000:
                break
            offset += len(chunk)
        return items

    def resolve_dir(self, path: str) -> Optional[str]:
        """
        只读解析目录 CID（不创建不存在的目录）
        """
        segments = [s for s in str(path or "/").split("/") if s]
        cid = "0"
        for name in segments:
            found = None
            for item in self.list_dir(cid):
                if str(item.get("fc")) == "0" and item.get("fn") == name:
                    found = str(item.get("fid"))
                    break
            if not found:
                return None
            cid = found
        return cid

    def ensure_dir(self, path: str) -> str:
        """
        按路径逐级解析目录 CID，不存在则创建
        """
        segments = [s for s in str(path or "/").split("/") if s]
        cid = "0"
        for name in segments:
            found = None
            for item in self.list_dir(cid):
                if str(item.get("fc")) == "0" and item.get("fn") == name:
                    found = str(item.get("fid"))
                    break
            if found:
                cid = found
                continue
            payload = self.request(
                "POST",
                "/open/folder/add",
                data={
                    "pid": int(cid or 0),
                    "file_name": name,
                },
            )
            created = (payload or {}).get("data") or {}
            new_cid = created.get("cid") or created.get("file_id")
            if not new_cid:
                raise U115Error(f"创建网盘目录失败：{name}")
            cid = str(new_cid)
        return cid

    def find_file(self, cid: str, name: str) -> Optional[Dict[str, Any]]:
        for item in self.list_dir(cid):
            if str(item.get("fc")) == "1" and item.get("fn") == name:
                return item
        return None

    # ---------------------------------------------------------------- 秒传

    def rapid_upload(
        self,
        cid: str,
        name: str,
        size: int,
        sha1: str,
        preid: str,
        sign_resolver=None,
    ) -> Tuple[bool, str]:
        """
        只做秒传：能秒传就创建网盘文件，不能就返回失败（不做真实上传）
        返回 (是否成功, 说明)
        """
        sha1 = str(sha1 or "").strip().upper()
        preid = str(preid or "").strip().upper()
        init_data = {
            "file_name": name,
            "file_size": size,
            "target": f"U_1_{cid}",
            "fileid": sha1,
            "preid": preid,
        }
        payload = self.request(
            "POST",
            "/open/upload/init",
            data=init_data,
            accepted_codes=(0, 20004, 700, 701),
        )
        data = (payload or {}).get("data") or {}

        # 115 的二次认证：要求回传某个字节区间的 SHA1
        code = data.get("code")
        sign_check = data.get("sign_check")
        if code in (700, 701) and sign_check and sign_resolver:
            sign_val = sign_resolver(sign_check)
            if sign_val:
                init_data.update(
                    {
                        "pick_code": data.get("pick_code"),
                        "sign_key": data.get("sign_key"),
                        "sign_val": sign_val,
                    }
                )
                payload = self.request(
                    "POST",
                    "/open/upload/init",
                    data=init_data,
                    accepted_codes=(0, 20004, 700, 701),
                )
                data = (payload or {}).get("data") or {}
                code = data.get("code")

        status = data.get("status")
        if status == 2:
            return True, "秒传成功"
        if status == 1:
            return False, "115 上没有相同内容，需要真实上传（本工具只做秒传）"
        return False, f"未命中秒传（status={status}, code={code}）"

    # ---------------------------------------------------------------- 真实上传

    @staticmethod
    def _part_size(size: int) -> int:
        """
        分片大小：目标 96 片左右，最小 16MB，按 MB 对齐
        """
        mb = 16 * 1024 * 1024
        if size <= mb:
            return mb
        target = -(-size // 96)
        return max(mb, ((target + mb - 1) // mb) * mb)

    @staticmethod
    def _sign_value(path: Path, sign_check: str) -> Optional[str]:
        """115 二次认证：回传指定字节区间的 SHA1（大写）"""
        try:
            start_text, end_text = str(sign_check).split("-")[:2]
            start, end = int(start_text), int(end_text)
            with open(path, "rb") as handle:
                handle.seek(start)
                chunk = handle.read(max(0, end - start) + 1)
            return hashlib.sha1(chunk).hexdigest().upper()
        except Exception:
            return None

    def real_upload(
        self,
        cid: str,
        name: str,
        path: Path,
        sha1: str,
        preid: str,
        progress=None,
    ) -> Tuple[bool, str]:
        """
        不能秒传时走真实上传（分片上传到 OSS，再由 115 回调建文件）
        返回 (是否成功, 说明)
        """
        try:
            size = path.stat().st_size
        except Exception as err:
            return False, f"读取文件失败：{err}"

        sha1 = str(sha1 or "").strip().upper()
        preid = str(preid or "").strip().upper()
        target_param = f"U_1_{cid}"
        init_data = {
            "file_name": name,
            "file_size": size,
            "target": target_param,
            "fileid": sha1,
            "preid": preid,
        }
        try:
            payload = self.request(
                "POST", "/open/upload/init", data=init_data,
                accepted_codes=(0, 20004, 700, 701),
            )
        except U115RiskError:
            raise
        except U115Error as err:
            return False, f"初始化上传失败：{err}"
        data = (payload or {}).get("data") or {}

        # 二次认证
        if data.get("code") in (700, 701) and data.get("sign_check"):
            sign_val = self._sign_value(path, data["sign_check"])
            if sign_val:
                init_data.update(
                    {
                        "pick_code": data.get("pick_code"),
                        "sign_key": data.get("sign_key"),
                        "sign_val": sign_val,
                    }
                )
                try:
                    payload = self.request(
                        "POST",
                        "/open/upload/init",
                        data=init_data,
                        accepted_codes=(0, 20004, 700, 701),
                    )
                except U115RiskError:
                    raise
                except U115Error as err:
                    return False, f"二次认证失败：{err}"
                data = (payload or {}).get("data") or {}

        if data.get("status") == 2:
            return True, "秒传成功"
        bucket_name = data.get("bucket")
        object_name = data.get("object")
        callback = data.get("callback")
        pick_code = data.get("pick_code")
        if not (bucket_name and object_name and callback):
            return False, f"没拿到上传参数（status={data.get('status')}）"

        # 上传凭证
        try:
            token = (self.request("GET", "/open/upload/get_token") or {}).get("data") or {}
        except U115RiskError:
            raise
        except U115Error as err:
            return False, f"获取上传凭证失败：{err}"
        endpoint = token.get("endpoint")
        ak = token.get("AccessKeyId")
        sk = token.get("AccessKeySecret")
        sts = token.get("SecurityToken")
        if not (endpoint and ak and sk):
            return False, "上传凭证不完整"

        # 断点续传（能拿到新回调就用新的）
        try:
            resume = (
                self.request(
                    "POST",
                    "/open/upload/resume",
                    data={
                        "file_size": size,
                        "target": target_param,
                        "fileid": sha1,
                        "pick_code": pick_code,
                    },
                )
                or {}
            ).get("data") or {}
            if resume.get("callback"):
                callback = resume["callback"]
        except U115RiskError:
            raise
        except Exception:
            pass

        callback_main = (
            callback.get("callback") if isinstance(callback, dict) else str(callback)
        )
        callback_var = (
            callback.get("callback_var") if isinstance(callback, dict) else None
        )
        if not callback_main:
            return False, "回调参数为空"
        cb_b64 = base64.b64encode((json.dumps(callback_main, ensure_ascii=False) if isinstance(callback_main, dict) else str(callback_main)).encode("utf-8")).decode()
        cbv_b64 = (
            base64.b64encode((json.dumps(callback_var, ensure_ascii=False) if isinstance(callback_var, dict) else str(callback_var)).encode("utf-8")).decode()
            if callback_var
            else None
        )

        part_size = self._part_size(size)
        logger.info(f"[115] 开始真实上传：{name}（{size} 字节，分片 {part_size} 字节）")
        try:
            with OssMultipart(endpoint, bucket_name, ak, sk, sts) as uploader:
                upload_id = uploader.init_multipart(object_name)
                parts: List[Tuple[int, str]] = []
                number = 1
                uploaded = 0
                with open(path, "rb") as handle:
                    while True:
                        chunk = handle.read(part_size)
                        if not chunk:
                            break
                        etag = uploader.upload_part(object_name, upload_id, number, chunk)
                        parts.append((number, etag))
                        uploaded += len(chunk)
                        if progress:
                            try:
                                pct = int(uploaded * 100 / size) if size > 0 else 100
                                progress(pct)
                            except Exception:
                                pass
                        if number % 10 == 0:
                            logger.info(f"[115] {name} 已上传 {uploaded}/{size} 字节")
                        number += 1
                result = uploader.complete(object_name, upload_id, parts, cb_b64, cbv_b64)
        except OssError as err:
            logger.error(f"[115] 真实上传失败：{name} - {err}")
            return False, str(err)
        except Exception as err:
            logger.error(f"[115] 真实上传异常：{name} - {err}")
            return False, f"异常：{err}"

        if isinstance(result, dict) and result.get("state") is False:
            return False, f"115 回调失败：{result}"
        logger.info(f"[115] 真实上传完成：{name}")
        return True, f"已上传（{len(parts)} 个分片）"
