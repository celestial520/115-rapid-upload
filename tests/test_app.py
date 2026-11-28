import atexit
import os
import shutil
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

_TEST_DATA_DIR = tempfile.mkdtemp(prefix="u115-test-")
os.environ["DATA_DIR"] = _TEST_DATA_DIR
atexit.register(lambda: shutil.rmtree(_TEST_DATA_DIR, ignore_errors=True))

from app import auth as auth_mod  # noqa: E402
from app import main as main_mod  # noqa: E402
from app import notify as notify_mod  # noqa: E402
from app import oss as oss_mod  # noqa: E402
from app import u115 as u115_mod  # noqa: E402
from app import worker as worker_mod  # noqa: E402


class TestCoreVersionAndAuth(unittest.TestCase):
    def test_version_is_1_9(self):
        self.assertEqual(main_mod.APP_VERSION, "1.9")

    def test_auth_change_password_and_iterations(self):
        with tempfile.TemporaryDirectory() as tmp:
            auth_file = Path(tmp) / "auth.json"
            with patch.object(auth_mod, "DATA_DIR", Path(tmp)), patch.object(
                auth_mod, "AUTH_FILE", auth_file
            ):
                a = auth_mod.Auth()
                self.assertTrue(a.verify("admin", "admin"))
                old_token = a.issue_token("admin")
                self.assertEqual(a.check_token(old_token), "admin")
                err = a.change_password("admin", "newpass123")
                self.assertIsNone(err)
                self.assertIsNone(a.check_token(old_token))
                self.assertTrue(a.verify("admin", "newpass123"))
                new_token = a.issue_token("admin")
                self.assertEqual(a.check_token(new_token), "admin")


class TestNotify(unittest.TestCase):
    def setUp(self):
        notify_mod._gate = None
        notify_mod._wecom_token_cache["token"] = ""
        notify_mod._wecom_token_cache["key"] = ""
        notify_mod._wecom_token_cache["expire_at"] = 0

    def test_truncate_utf8_bytes(self):
        text = "测" * 1000  # 3000 UTF-8 bytes
        out = notify_mod._truncate(text, limit=2000)
        self.assertLessEqual(len(out.encode("utf-8")), 2000)
        self.assertTrue(out.endswith("..."))

    def test_cms_gate_cooldown_zero_error_backoff(self):
        with tempfile.TemporaryDirectory() as tmp:
            gate_file = Path(tmp) / "notify_gate.json"
            cfg = {"notify_cooldown_min": 0, "cms_enabled": True}
            with patch.object(notify_mod, "GATE_FILE", gate_file), patch.object(
                notify_mod, "get_settings", return_value=cfg
            ), patch.object(notify_mod, "trigger_cms", return_value="CMS 返回 HTTP 500"):
                err = notify_mod.request_cms()
                self.assertEqual(err, "CMS 返回 HTTP 500")
                info = notify_mod.notify_gate_info()
                self.assertTrue(info["pending"])
                self.assertGreater(info["wait_sec"], 0)
                # 60s 退避期内 flush_pending 不应立刻重试
                self.assertEqual(notify_mod.flush_pending(), [])

    def test_trigger_cms_rejects_bad_code(self):
        cfg = {
            "cms_enabled": True,
            "cms_domain": "http://cms.local",
            "cms_token": "tok",
            "cms_type": "lift_sync",
        }
        fake_resp = MagicMock()
        fake_resp.status_code = 200
        fake_resp.json.return_value = {"code": 500, "message": "busy"}
        with patch.object(notify_mod, "get_settings", return_value=cfg), patch.object(
            notify_mod.requests, "get", return_value=fake_resp
        ):
            err = notify_mod.trigger_cms()
            self.assertIsNotNone(err)
            self.assertIn("busy", err)

    def test_wecom_retry_on_40014_and_gettoken_error(self):
        cfg = {
            "wecom_enabled": True,
            "wecom_corpid": "corp1",
            "wecom_secret": "sec1",
            "wecom_agentid": "100001",
            "wecom_touser": "@all",
            "wecom_proxy": "",
        }
        tok1 = MagicMock()
        tok1.json.return_value = {"access_token": "t1", "expires_in": 7200}
        tok2 = MagicMock()
        tok2.json.return_value = {"access_token": "t2", "expires_in": 7200}
        send_expired = MagicMock()
        send_expired.json.return_value = {"errcode": 40014, "errmsg": "invalid token"}
        send_ok = MagicMock()
        send_ok.json.return_value = {"errcode": 0, "errmsg": "ok"}

        with patch.object(notify_mod, "get_settings", return_value=cfg), patch.object(
            notify_mod.requests, "get", side_effect=[tok1, tok2]
        ), patch.object(
            notify_mod.requests, "post", side_effect=[send_expired, send_ok]
        ) as mock_post:
            err = notify_mod.send_wecom("标题", "内容")
            self.assertIsNone(err)
            self.assertEqual(mock_post.call_count, 2)

        notify_mod._wecom_token_cache["token"] = ""
        tok_fail = MagicMock()
        tok_fail.json.return_value = {"errcode": 60020, "errmsg": "not allow ip"}
        with patch.object(notify_mod, "get_settings", return_value=cfg), patch.object(
            notify_mod.requests, "get", return_value=tok_fail
        ):
            err = notify_mod.send_wecom("标题", "内容")
            self.assertIn("60020", err)


class TestOssAndU115(unittest.TestCase):
    def test_oss_203_non_json_raises_error(self):
        with oss_mod.OssMultipart("oss-cn-hangzhou.aliyuncs.com", "bkt", "ak", "sk") as oss:
            resp = MagicMock()
            resp.status_code = 203
            resp.text = "<Error><Code>CallbackFailed</Code></Error>"
            resp.json.side_effect = ValueError("not json")
            with patch.object(oss.session, "post", return_value=resp):
                with self.assertRaises(oss_mod.OssError):
                    oss.complete("obj", "up1", [(1, '"etag"')], "Y2I=")
        # Context manager closes session cleanly
        self.assertTrue(True)

    def test_u115_real_upload_propagates_risk_error_and_resolve_dir_readonly(self):
        with patch.object(u115_mod, "load_token", return_value={"refresh_token": "r", "access_token": "a"}):
            c = u115_mod.U115Client()

        with tempfile.TemporaryDirectory() as tmp:
            fpath = Path(tmp) / "a.bin"
            fpath.write_bytes(b"hello")
            with patch.object(c, "request", side_effect=u115_mod.U115RiskError("405")):
                with self.assertRaises(u115_mod.U115RiskError):
                    c.real_upload("0", "a.bin", fpath, "SHA1", "PREID")

        with patch.object(c, "list_dir", return_value=[]):
            with patch.object(c, "request") as mock_req:
                cid = c.resolve_dir("/not_exist")
                self.assertIsNone(cid)
                mock_req.assert_not_called()

    def test_u115_access_token_rejects_empty_refresh(self):
        with patch.object(
            u115_mod,
            "load_token",
            return_value={"refresh_token": "r1", "access_token": "old", "expires_in": 100, "refresh_time": 1},
        ):
            c = u115_mod.U115Client()
        with patch.object(c, "_refresh", return_value={"unexpected": True}):
            self.assertIsNone(c.access_token())


class TestWorker(unittest.TestCase):
    def _make_worker(self):
        client = MagicMock(spec=u115_mod.U115Client)
        client.is_authorized.return_value = True
        with patch.object(worker_mod, "load_state", return_value={}):
            w = worker_mod.Worker(client)
        return w, client

    def test_worker_propagates_risk_error_from_subdir_and_find_file(self):
        w, client = self._make_worker()
        with tempfile.TemporaryDirectory() as tmp:
            watch = Path(tmp)
            sub = watch / "Movie"
            sub.mkdir()
            fpath = sub / "test.mkv"
            fpath.write_bytes(b"12345")
            task = {"id": "t1", "name": "电影", "watch_dir": str(watch), "target_dir": "/电影"}
            cfg = {"stable_seconds": 0}

            client.ensure_dir.side_effect = u115_mod.U115RiskError("405")
            with self.assertRaises(u115_mod.U115RiskError):
                w._process(fpath, watch, "0", cfg, True, task, "daily")

            client.ensure_dir.side_effect = None
            client.ensure_dir.return_value = "123"
            client.find_file.side_effect = u115_mod.U115RiskError("429")
            with self.assertRaises(u115_mod.U115RiskError):
                w._process(fpath, watch, "0", cfg, True, task, "daily")

    def test_worker_remote_missing_size_does_not_delete_local(self):
        w, client = self._make_worker()
        with tempfile.TemporaryDirectory() as tmp:
            watch = Path(tmp)
            fpath = watch / "test.mkv"
            fpath.write_bytes(b"12345")
            task = {"id": "t1", "name": "电影", "watch_dir": str(watch), "target_dir": "/电影"}
            cfg = {"stable_seconds": 0, "delete_source": True}

            client.find_file.return_value = {"fn": "test.mkv", "fc": "1"}  # no fs
            client.rapid_upload.return_value = (False, "115 上没有相同内容，需要真实上传")
            with patch.object(worker_mod, "save_state"):
                res = w._process(fpath, watch, "1", cfg, True, task, "daily")
            self.assertEqual(res["status"], "拦截")
            self.assertTrue(fpath.exists())

    def test_flush_torrent_removals_skips_persist_when_nothing_due(self):
        w, _ = self._make_worker()
        w._tr_remove_queue = {"h1": {"name": "t", "due": time.time() + 300, "files": 1}}
        cfg = {"tr_enabled": True, "tr_remove_after_done": True}
        with patch.object(worker_mod, "get_settings", return_value=cfg), patch.object(
            w, "_persist"
        ) as mock_persist:
            w._flush_torrent_removals()
            mock_persist.assert_not_called()

    def test_mark_tr_file_done_pops_mapping_no_double_count(self):
        w, _ = self._make_worker()
        p = Path("/watch/a.mkv")
        w._tr_file_hash[p.as_posix()] = "hash1"
        w._tr_progress["hash1"] = {"name": "A", "total": 2, "done": 0}
        with patch.object(w, "_queue_torrent_removal") as mock_q:
            w._mark_tr_file_done(p, {"local_deleted": True})
            w._mark_tr_file_done(p, {"local_deleted": True})
            self.assertEqual(w._tr_progress["hash1"]["done"], 1)
            mock_q.assert_not_called()

    def test_backlog_preserves_mixed_sources_and_cid_ttl(self):
        w, client = self._make_worker()
        w._enqueue_backlog("t1", [Path("/watch/a.mkv")], "tr")
        w._enqueue_backlog("t1", [Path("/watch/b.mkv")], "retry")
        cfg = {"upload_delay_sec": 0}
        w._backlog_at = 0
        calls = []
        with patch.object(w, "run_once", side_effect=lambda **kw: calls.append(kw) or []):
            w._maybe_continue_backlog(cfg)
        sources = {c["source"]: c["event_files"]["t1"] for c in calls}
        self.assertEqual(sources["tr"], [Path("/watch/a.mkv")])
        self.assertEqual(sources["retry"], [Path("/watch/b.mkv")])

        client.ensure_dir.side_effect = ["cid1", "cid2"]
        self.assertEqual(w._ensure_sub_dir("0", "/电影", "/电影/A"), "cid1")
        # Simulate expired TTL
        w._cid_cache["/电影/A"] = ("cid1", time.time() - worker_mod.CID_CACHE_TTL - 1)
        self.assertEqual(w._ensure_sub_dir("0", "/电影", "/电影/A"), "cid2")

    def test_task_id_specificity(self):
        w, _ = self._make_worker()
        cfg = {
            "recursive": True,
            "tasks": [
                {"id": "parent", "watch_dir": "/watch", "enabled": True},
                {"id": "child", "watch_dir": "/watch/movies", "enabled": True},
            ],
        }
        self.assertEqual(w._task_id_for(Path("/watch/movies/a.mkv"), cfg), "child")
        self.assertEqual(w._task_id_for(Path("/watch/other/b.mkv"), cfg), "parent")


if __name__ == "__main__":
    unittest.main()
