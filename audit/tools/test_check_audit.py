"""python audit/tools/test_check_audit.py : the checker must pass good records and fail broken ones."""
import pathlib, shutil, subprocess, sys, tempfile, unittest

SOURCE = pathlib.Path(__file__).resolve().parent.parent


class CheckerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.root = pathlib.Path(self.tmp.name)
        shutil.copytree(SOURCE, self.root / "audit", ignore=shutil.ignore_patterns("__pycache__", "BASELINE.csv"))
        # start from empty records, so the tests also work during a real audit
        heads = {"COVERAGE": "path,depth,status,note", "REQUIREMENTS": "id,kind,text,acceptance,status,note",
                 "TRACE": "req,design,code,test,evidence,verdict,action",
                 "FINDINGS": "id,severity,status,level,requirement,where,finding,evidence,note",
                 "RISKS": "id,risk,effect,response,status", "DECISIONS": "id,date,decision,reason"}
        for n, h in heads.items():
            self.put(f"audit/registers/{n}.csv", h + "\n")
        shutil.rmtree(self.root / "audit/evidence")
        (self.root / "audit/evidence").mkdir()
        self.put("audit/evidence/MANIFEST.csv", "path,hash\n")
        self.put("audit/STATE.json", '{"mode": "audit", "next": "A0", "done": []}')
        self.put("app.py", "x = 1\n")
        self.put(".gitignore", "__pycache__/\n")
        self.git("init", "-q")
        self.run_tool("baseline.py")
        self.git("add", "-A")
        self.git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "base")

    def tearDown(self):
        self.tmp.cleanup()

    def put(self, path, text):
        (self.root / path).write_text(text, encoding="utf-8")

    def git(self, *a):
        subprocess.run(["git", "-C", str(self.root), *a], check=True, capture_output=True)

    def run_tool(self, name):
        return subprocess.run([sys.executable, str(self.root / "audit/tools" / name)], capture_output=True, text=True)

    def expect(self, message):
        r = self.run_tool("check_audit.py")
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn(message, r.stdout)

    def finding(self, row):
        self.put("audit/registers/FINDINGS.csv",
                 "id,severity,status,level,requirement,where,finding,evidence,note\n" + row)

    def test_clean_passes(self):
        r = self.run_tool("check_audit.py")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)

    def test_changed_project_file(self):
        self.put("app.py", "x = 2\n")
        self.expect("changed during audit: app.py")

    def test_line_endings_are_not_a_change(self):
        (self.root / "app.py").write_bytes(b"x = 1\r\n")
        r = self.run_tool("check_audit.py")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)

    def test_new_project_file(self):
        self.put("new.py", "")
        self.expect("no coverage row: new.py")

    def test_confirmed_without_evidence(self):
        self.finding("F-1,S1,CONFIRMED,,,a,b,,\n")
        self.expect("needs evidence")

    def test_duplicate_id(self):
        self.finding("F-1,S3,LEAD,,,a,b,,\nF-1,S3,LEAD,,,a,b,,\n")
        self.expect("duplicate F-1")

    def test_deleted_row(self):
        self.put("audit/registers/COVERAGE.csv", "path,depth,status,note\n")
        self.expect("app.py was deleted")

    def test_unlisted_evidence(self):
        self.put("audit/evidence/log.txt", "x")
        self.expect("evidence not listed")

    def test_unknown_requirement(self):
        self.put("audit/registers/TRACE.csv", "req,design,code,test,evidence,verdict,action\nR-9,,,,,,\n")
        self.expect("unknown requirement R-9")


if __name__ == "__main__":
    unittest.main()
