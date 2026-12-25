import re
import shutil
import subprocess
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SAFE_DEPLOY = REPO_ROOT / "deploy" / "safe_deploy.sh"
CANARY_CONF = REPO_ROOT / "deploy" / "nginx_dl_v3_canary.conf"
SOAK_SCRIPT = REPO_ROOT / "deploy" / "soak_test.sh"
EARLYOOM_DEFAULT = REPO_ROOT / "deploy" / "earlyoom.default"


class TestSafeDeployV3(unittest.TestCase):
    def _find_working_bash(self) -> str | None:
        candidates = [
            r"C:\Program Files\Git\bin\bash.exe",
            r"C:\Program Files (x86)\Git\bin\bash.exe",
        ]
        found = shutil.which("bash")
        if found:
            candidates.append(found)
        for candidate in candidates:
            if not candidate or not Path(candidate).exists():
                continue
            try:
                probe = subprocess.run(
                    [candidate, "--version"],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
            except OSError:
                continue
            if probe.returncode == 0:
                return candidate
        return None

    def _bash_syntax_check(self, script_path: Path) -> None:
        bash = self._find_working_bash()
        if not bash:
            self.skipTest("working bash not available on this host")
        proc = subprocess.run(
            [bash, "-n", str(script_path)],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr or proc.stdout)

    def test_safe_deploy_bash_syntax(self) -> None:
        self._bash_syntax_check(SAFE_DEPLOY)

    def test_soak_script_bash_syntax(self) -> None:
        self._bash_syntax_check(SOAK_SCRIPT)

    def test_safe_deploy_dual_plane_stream_gate(self) -> None:
        text = SAFE_DEPLOY.read_text(encoding="utf-8")
        # Both control plane and dataplane socket stats endpoints are configured.
        self.assertIn("http://127.0.0.1:8000/stream/stats", text)
        self.assertIn("/run/tg-stremio/dataplane.sock", text)
        self.assertIn("/internal/stats", text)
        # Socket check is guarded by existence test (-S).
        self.assertRegex(text, r'if\s+\[\s+-S\s+"\$\{DATAPLANE_SOCK\}"\s+\]')
        # Dual-plane check runs via check_active_streams_twice separated by 2s.
        self.assertIn('STREAM_GATE_DELAY_SECONDS="${STREAM_GATE_DELAY_SECONDS:-2}"', text)
        fn_match = re.search(
            r"check_active_streams_twice\(\)\s*\{(?P<body>.*?)\n\}",
            text,
            re.DOTALL,
        )
        self.assertIsNotNone(fn_match)
        body = fn_match.group("body")
        self.assertEqual(len(re.findall(r"\bcheck_active_streams\b", body)), 2)
        self.assertIn('sleep "${STREAM_GATE_DELAY_SECONDS}"', body)
        # Called at least twice (initial gate + pre-recreate TOCTOU gate).
        calls = re.findall(r"^check_active_streams_twice$", text, re.MULTILINE)
        self.assertGreaterEqual(len(calls), 2)

    def test_safe_deploy_preserves_image_ref_wgkernel_and_rollback(self) -> None:
        text = SAFE_DEPLOY.read_text(encoding="utf-8")
        self.assertIn('IMAGE_REF="${IMAGE_REF:-}"', text)
        self.assertIn("docker-compose.wgkernel.yml", text)
        self.assertIn('PREV_IMAGE="${PREV_IMAGE:-telegram-stremio:prev}"', text)
        self.assertIn("Rollback command", text)
        self.assertIn("docker tag ${PREV_IMAGE} ${IMAGE}", text)
        self.assertIn('compose build "${SERVICE}"', text)

    def test_nginx_dl_v3_canary_conf(self) -> None:
        text = CANARY_CONF.read_text(encoding="utf-8")
        self.assertIn("location /dl-v3/", text)
        self.assertIn("proxy_pass http://unix:/run/tg-stremio/dataplane.sock:/dl/;", text)
        self.assertIn("proxy_buffering off;", text)
        self.assertIn("proxy_http_version 1.1;", text)
        self.assertIn('proxy_set_header Connection "";', text)
        self.assertIn("X-Accel-Redirect", text)
        self.assertIn("nginx -s reload", text)

    def test_soak_test_bounded_and_mem_guarded(self) -> None:
        text = SOAK_SCRIPT.read_text(encoding="utf-8")
        self.assertIn('CYCLES="${CYCLES:-5}"', text)
        self.assertIn('HEAD_BYTES="${HEAD_BYTES:-262144}"', text)
        self.assertIn('PLAYBACK_BYTES="${PLAYBACK_BYTES:-4194304}"', text)
        self.assertIn('MEM_MIN_MIB="${MEM_MIN_MIB:-180}"', text)
        self.assertIn("MemAvailable", text)
        self.assertIn("/stream/stats", text)
        self.assertIn("rewind", text.lower())
        self.assertIn("PICKER_URL", text)

    def test_earlyoom_startup_margin(self) -> None:
        text = EARLYOOM_DEFAULT.read_text(encoding="utf-8")
        match = re.search(r'^EARLYOOM_ARGS="([^"]+)"', text, re.MULTILINE)
        self.assertIsNotNone(match)
        args = match.group(1)
        self.assertIn("-m 14,8", args)
        self.assertNotIn("-m 20,12", args)
        self.assertIn("-s 100,100", args)
        self.assertIn("--prefer '^python$'", args)
        self.assertIn("2026-12-26", text)


if __name__ == "__main__":
    unittest.main()
