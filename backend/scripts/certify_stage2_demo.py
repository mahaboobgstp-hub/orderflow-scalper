"""Poll the isolated Singapore Stage 2 live certification runner."""
import json
import os
import time
import urllib.request


def main():
    url = os.environ["STAGE2_CERT_URL"]
    last_error = None
    for _ in range(60):
        try:
            with urllib.request.urlopen(url, timeout=10) as response:
                result = json.loads(response.read().decode("utf-8"))
            if result.get("result") == "PASS":
                print(json.dumps(result, indent=2))
                return
            if result.get("result") == "FAILED":
                raise AssertionError(
                    f"Stage 2 live Demo certification failed: {result.get('error_type')}: {result.get('error')}"
                )
            last_error = "Certification runner is still running"
        except AssertionError:
            raise
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {str(exc)[:200]}"
        time.sleep(5)
    raise RuntimeError(f"Stage 2 certification timed out: {last_error}")


if __name__ == "__main__":
    main()
