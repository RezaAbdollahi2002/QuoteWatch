"""Run against a fresh, dedicated demo instance. Changes the synthetic feed."""
import json
import time
import urllib.request


def request(path, post=False):
    req = urllib.request.Request("http://127.0.0.1:8080/" + path,
                                 data=b"" if post else None, headers={"X-Demo": "1"})
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.loads(response.read() or b"null")


def wait_for(predicate, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            data = request("stats")
            if predicate(data):
                return data
        except OSError:
            pass
        time.sleep(1)
    raise TimeoutError("Expected quote window did not arrive")


if __name__ == "__main__":
    wait_for(lambda d: d["feeds"]["Partner"][0] >= 1)
    try:
        request("shift", True)
        window = wait_for(lambda d: d["analysis"]["Partner"]["shifted"]
                          and d["analysis"]["Partner"]["anomalies"] > 0)
        print(window["analysis"])
        assert "Partner" in request("report", True)["summary"]
        request("break", True)
        wait_for(lambda d: d["analysis"]["Partner"]["overweight"] > 0)
        assert "units" in request("report", True)["summary"]
    finally:
        request("restore", True)
    assert request("stats")["mode"] == "normal"
    print("Shift, unit failure, investigation and reset passed")
