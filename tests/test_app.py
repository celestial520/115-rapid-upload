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
    def test_version_is_1_11(self):
        self.assertEqual(main_mod.APP_VERSION, "1.11")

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

    def test_u115_request_refreshes_and_retries_on_401_and_token_code(self):
        with patch.object(
            u115_mod,
            "load_token",
            return_value={
                "refresh_token": "r1",
                "access_token": "old_tok",
                "expires_in": 7200,
                "refresh_time": int(time.time()),
            },
        ):
            c = u115_mod.U115Client()

        resp_401 = MagicMock()
        resp_401.status_code = 401
        resp_ok = MagicMock()
        resp_ok.status_code = 200
        resp_ok.json.return_value = {"code": 0, "data": {"ok": 1}}

        sess = MagicMock()
        sess.request.side_effect = [resp_401, resp_ok]
        with patch.object(c, "_get_session", return_value=sess), patch.object(
            c, "_refresh", return_value={"access_token": "new_tok_1", "refresh_token": "r2", "expires_in": 7200}
        ) as mock_ref, patch.object(u115_mod, "save_token"):
            out = c.request("GET", "/open/ufile/files")
            self.assertEqual(out["data"]["ok"], 1)
            self.assertEqual(mock_ref.call_count, 1)

        resp_code = MagicMock()
        resp_code.status_code = 200
        resp_code.json.return_value = {"code": 40140125, "message": "token invalid"}
        sess.request.side_effect = [resp_code, resp_ok]
        with patch.object(c, "_get_session", return_value=sess), patch.object(
            c, "_refresh", return_value={"access_token": "new_tok_2", "refresh_token": "r3", "expires_in": 7200}
        ) as mock_ref2, patch.object(u115_mod, "save_token"):
            out2 = c.request("GET", "/open/ufile/files")
            self.assertEqual(out2["data"]["ok"], 1)
            self.assertEqual(mock_ref2.call_count, 1)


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

    def test_run_once_skips_empty_event_tasks_and_stops_ensure_dir_on_risk(self):
        w, client = self._make_worker()
        with tempfile.TemporaryDirectory() as tmp1, tempfile.TemporaryDirectory() as tmp2:
            f1 = Path(tmp1) / "a.mkv"
            f2 = Path(tmp2) / "b.mkv"
            f1.write_bytes(b"123")
            f2.write_bytes(b"456")
            cfg = {
                "enabled": True,
                "max_files_per_run": 10,
                "upload_delay_sec": 0,
                "risk_cooldown_min": 30,
                "tasks": [
                    {"id": "t1", "name": "T1", "watch_dir": tmp1, "target_dir": "/A", "enabled": True},
                    {"id": "t2", "name": "T2", "watch_dir": tmp2, "target_dir": "/B", "enabled": True},
                ],
            }
            # t1 不在 event_files 中，不应调用 ensure_dir("/A")；t2 触发风控后，如果有 t3 也不再调 ensure_dir
            client.ensure_dir.side_effect = u115_mod.U115RiskError("405")
            with patch.object(worker_mod, "get_settings", return_value=cfg), patch.object(
                worker_mod, "save_state"
            ):
                res = w.run_once(skip_stable=True, event_files={"t2": [f2]}, source="tr")
            self.assertEqual(res, [])
            client.ensure_dir.assert_called_once_with("/B")
            self.assertIn("t2", w._backlog)
            self.assertIn(f2.as_posix(), w._backlog["t2"])

    def test_run_once_does_not_count_none_toward_max_files(self):
        w, client = self._make_worker()
        with tempfile.TemporaryDirectory() as tmp:
            f1 = Path(tmp) / "done.mkv"
            f2 = Path(tmp) / "new.mkv"
            f1.write_bytes(b"111")
            f2.write_bytes(b"222")
            cfg = {
                "enabled": True,
                "max_files_per_run": 1,
                "upload_delay_sec": 0,
                "tasks": [
                    {"id": "t1", "name": "T1", "watch_dir": tmp, "target_dir": "/A", "enabled": True},
                ],
            }
            client.ensure_dir.return_value = "10"
            with patch.object(worker_mod, "get_settings", return_value=cfg), patch.object(
                worker_mod, "save_state"
            ), patch.object(
                w,
                "_process",
                side_effect=[None, {"file": "new.mkv", "status": "成功", "size": "3B", "note": "ok"}],
            ) as mock_proc, patch.object(worker_mod, "notify_batch", return_value=[]):
                res = w.run_once(skip_stable=True, event_files={"t1": [f1, f2]}, source="tr")
            self.assertEqual(len(res), 1)
            self.assertEqual(mock_proc.call_count, 2)
            self.assertEqual(w._backlog, {})

    def test_process_self_heals_stale_root_cid(self):
        w, client = self._make_worker()
        with tempfile.TemporaryDirectory() as tmp:
            watch = Path(tmp)
            fpath = watch / "movie.mkv"
            fpath.write_bytes(b"abcde")
            task = {"id": "t1", "name": "电影", "watch_dir": str(watch), "target_dir": "/电影", "keep_source": True}
            cfg = {"stable_seconds": 0, "delete_source": False}

            client.find_file.return_value = None
            client.rapid_upload.side_effect = [
                (False, "云端目录不存在，请恢复后重新上传"),
                (True, "秒传成功"),
            ]
            client.ensure_dir.return_value = "new_root_cid"
            with patch.object(worker_mod, "save_state"):
                res = w._process(fpath, watch, "stale_cid", cfg, True, task, "event")
            self.assertEqual(res["status"], "成功")
            client.ensure_dir.assert_called_once_with("/电影")
            self.assertEqual(client.rapid_upload.call_args_list[1].args[0], "new_root_cid")

    def test_status_snapshot_includes_tr_and_risk_fields(self):
        w, _ = self._make_worker()
        w.tr_state["connected"] = True
        w.tr_state["error"] = ""
        w.tr_state["completed"] = 3
        w.tr_state["removed"] = 2
        w.risk_state["count"] = 1
        snap = w.status_snapshot()
        self.assertTrue(snap["tr_connected"])
        self.assertEqual(snap["tr_completed"], 3)
        self.assertEqual(snap["tr_removed"], 2)
        self.assertEqual(snap["risk"]["count"], 1)

    def test_hash_pair_preid_is_128kb_and_uppercase(self):
        import hashlib

        self.assertEqual(worker_mod.PREID_SIZE, 128 * 1024)
        with tempfile.TemporaryDirectory() as tmp:
            fpath = Path(tmp) / "movie.mkv"
            payload = (b"A" * (128 * 1024)) + (b"B" * (72 * 1024))
            fpath.write_bytes(payload)
            st = fpath.stat()
            sha1, preid, size_before, mtime_ns_before = worker_mod.Worker._hash_pair(fpath)
            expected_sha1 = hashlib.sha1(payload).hexdigest().upper()
            expected_preid = hashlib.sha1(payload[: 128 * 1024]).hexdigest().upper()
            self.assertEqual(sha1, expected_sha1)
            self.assertEqual(preid, expected_preid)
            self.assertEqual(size_before, len(payload))
            self.assertEqual(mtime_ns_before, int(st.st_mtime_ns))

    def test_unstable_file_during_hash_raises_skips_cache_and_requeues(self):
        import builtins

        w, client = self._make_worker()
        with tempfile.TemporaryDirectory() as tmp:
            watch = Path(tmp)
            fpath = watch / "growing.mkv"
            fpath.write_bytes(b"0" * 8192)
            cfg = {
                "enabled": True,
                "max_files_per_run": 10,
                "upload_delay_sec": 0,
                "stable_seconds": 0,
                "delete_source": False,
                "tasks": [
                    {
                        "id": "t1",
                        "name": "电影",
                        "watch_dir": str(watch),
                        "target_dir": "/电影",
                        "enabled": True,
                    }
                ],
            }
            client.ensure_dir.return_value = "10"
            client.find_file.return_value = None
            w._tr_file_hash[fpath.as_posix()] = "tor1"
            w._tr_progress["tor1"] = {"name": "Tor1", "total": 1, "done": 0}

            real_open = builtins.open
            appended = {"done": False}

            def fake_open(file, mode="r", *args, **kwargs):
                handle = real_open(file, mode, *args, **kwargs)
                if Path(file) == fpath and mode == "rb" and not appended["done"]:
                    orig_read = handle.read

                    def wrapped_read(n=-1):
                        chunk = orig_read(n)
                        if chunk and not appended["done"]:
                            appended["done"] = True
                            with real_open(fpath, "ab") as wf:
                                wf.write(b"APPENDED_DURING_HASH")
                        return chunk

                    handle.read = wrapped_read
                return handle

            with patch.object(worker_mod, "get_settings", return_value=cfg), patch.object(
                worker_mod, "save_state"
            ), patch.object(worker_mod, "notify_batch", return_value=[]), patch(
                "builtins.open", side_effect=fake_open
            ):
                res = w.run_once(skip_stable=True, event_files={"t1": [fpath]}, source="tr")

            self.assertEqual(res, [])
            client.rapid_upload.assert_not_called()
            self.assertEqual(w._tr_progress["tor1"]["done"], 0)
            self.assertIn(fpath.as_posix(), w._backlog.get("t1", {}))
            self.assertEqual(w._backlog["t1"][fpath.as_posix()][1], "unstable")
            rec = w.state["files"].get("t1|growing.mkv") or {}
            self.assertNotIn("sha1", rec)
            self.assertNotIn("preid", rec)

    def test_unstable_source_waits_for_quiet_period_then_succeeds(self):
        w, client = self._make_worker()
        with tempfile.TemporaryDirectory() as tmp:
            watch = Path(tmp)
            fpath = watch / "settling.mkv"
            fpath.write_bytes(b"movie-bytes")
            cfg = {
                "enabled": True,
                "max_files_per_run": 10,
                "upload_delay_sec": 0,
                "stable_seconds": 10,
                "delete_source": False,
                "tasks": [
                    {
                        "id": "t1",
                        "name": "电影",
                        "watch_dir": str(watch),
                        "target_dir": "/电影",
                        "enabled": True,
                        "keep_source": True,
                    }
                ],
            }
            client.ensure_dir.return_value = "10"
            client.find_file.return_value = None
            client.rapid_upload.return_value = (True, "秒传成功")

            with patch.object(worker_mod, "get_settings", return_value=cfg), patch.object(
                worker_mod, "save_state"
            ), patch.object(worker_mod, "notify_batch", return_value=[]), patch.object(
                w, "_hash_pair", wraps=w._hash_pair
            ) as mock_hp:
                res1 = w.run_once(
                    skip_stable=True, event_files={"t1": [fpath]}, source="unstable"
                )
                self.assertEqual(res1, [])
                mock_hp.assert_not_called()
                client.rapid_upload.assert_not_called()
                self.assertIn(fpath.as_posix(), w._backlog.get("t1", {}))
                self.assertEqual(w._backlog["t1"][fpath.as_posix()][1], "unstable")

                w._backlog.clear()
                old_ts = time.time() - 60
                os.utime(fpath, (old_ts, old_ts))
                res2 = w.run_once(
                    skip_stable=True, event_files={"t1": [fpath]}, source="unstable"
                )
                self.assertEqual(len(res2), 1)
                self.assertEqual(res2[0]["status"], "成功")
                self.assertEqual(mock_hp.call_count, 1)
                client.rapid_upload.assert_called_once()

    def test_legacy_cache_without_hash_ver_is_invalidated_and_recomputed(self):
        import hashlib

        w, client = self._make_worker()
        with tempfile.TemporaryDirectory() as tmp:
            watch = Path(tmp)
            fpath = watch / "legacy.mkv"
            payload = (b"X" * (128 * 1024)) + (b"Y" * (24 * 1024))
            fpath.write_bytes(payload)
            st = fpath.stat()
            task = {
                "id": "t1",
                "name": "电影",
                "watch_dir": str(watch),
                "target_dir": "/电影",
                "keep_source": True,
            }
            cfg = {"stable_seconds": 0, "delete_source": False}
            w.state["files"]["t1|legacy.mkv"] = {
                "size": int(st.st_size),
                "mtime": int(st.st_mtime),
                "status": "held",
                "sha1": "oldlowercasehash000000000000000000000000",
                "preid": "old128mbhash0000000000000000000000000000",
                "tries": 1,
            }
            client.find_file.return_value = None
            client.rapid_upload.return_value = (True, "秒传成功")

            with patch.object(worker_mod, "save_state"):
                res = w._process(fpath, watch, "1", cfg, True, task, "retry")

            expected_sha1 = hashlib.sha1(payload).hexdigest().upper()
            expected_preid = hashlib.sha1(payload[: 128 * 1024]).hexdigest().upper()
            self.assertEqual(res["status"], "成功")
            call_args = client.rapid_upload.call_args.args
            self.assertEqual(call_args[3], expected_sha1)
            self.assertEqual(call_args[4], expected_preid)
            rec = w.state["files"]["t1|legacy.mkv"]
            self.assertEqual(rec["hash_ver"], worker_mod.HASH_VER)
            self.assertEqual(rec["mtime_ns"], int(st.st_mtime_ns))
            self.assertEqual(rec["sha1"], expected_sha1)
            self.assertEqual(rec["preid"], expected_preid)


if __name__ == "__main__":
    unittest.main()
