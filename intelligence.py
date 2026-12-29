"""Read-only incident investigation over a rolling window of synthetic quotes."""
from functools import lru_cache
import json
import os
import random
import urllib.request

from scipy.stats import ks_2samp
from sklearn.ensemble import IsolationForest

MIN_SAMPLE = 40
DRIFT_LIMIT = 0.30


@lru_cache(maxsize=1)
def baseline():
    rng = random.Random(42)
    training = [[int(rng.triangular(2200, 6400, 3900)), rng.randint(1998, 2027)] for _ in range(3000)]
    model = IsolationForest(n_estimators=100, contamination=.01, random_state=42)
    return model.fit(training), [row[0] for row in training]


def analyze(rows, sources):
    model, reference = baseline()
    feeds = {s: dict(n=0, anomalies=0, drift=None, shifted=False, errors=0,
                     overweight=0, example=None) for s in sources}
    weights = {s: [] for s in sources}
    samples, owners = [], []
    for source, issue, raw in rows:
        if source not in feeds:
            continue
        feed = feeds[source]
        feed["n"] += 1
        feed["errors"] += int(bool(issue))
        q = json.loads(raw)
        w, y = q.get("weight_lb"), q.get("year")
        if type(w) is int and 1 <= w <= 10**9:
            weights[source].append(w)
            feed["overweight"] += int(w > 12000)
            if not issue and type(y) is int:
                samples.append([w, y])
                owners.append(source)
    if samples:
        for source, sample, flag in zip(owners, samples, model.predict(samples)):
            if flag == -1:
                feeds[source]["anomalies"] += 1
                feeds[source]["example"] = dict(weight_lb=sample[0], year=sample[1])
    for source, values in weights.items():
        if len(values) >= MIN_SAMPLE:
            distance = float(ks_2samp(reference, values, method="asymp").statistic)
            feeds[source].update(drift=round(distance, 4), shifted=distance >= DRIFT_LIMIT)
    return feeds


def investigate(feeds):
    """Rank feeds, inspect the leading signal, and recommend one read-only check."""
    def priority(name):
        f = feeds[name]
        return (f["shifted"], (f["errors"] + f["anomalies"]) / max(f["n"], 1))

    findings = []
    for name in sorted(feeds, key=priority, reverse=True):
        f = feeds[name]
        n = f["n"]
        if not n:
            continue
        if f["overweight"]:
            action = "Compare the upstream weight units with the pounds field."
        elif f["shifted"]:
            action = "Check whether the vehicle mix or the source mapping changed."
        elif f["errors"] >= max(5, n * .10):
            action = "Inspect the rejected records for missing fields."
        elif f["anomalies"] >= max(4, n * .08):
            action = "Review unusual weight and year combinations."
        else:
            continue
        findings.append(f'{name} · {f["errors"]}/{n} rule failures, '
                        f'{f["anomalies"]} ML outliers. {action}')
    if not findings:
        findings.append("No alert threshold crossed. Keep collecting quotes.")
    return " ".join(findings)


def report(feeds, opener=urllib.request.urlopen):
    result = {"summary": investigate(feeds), "model": None}
    endpoint = os.getenv("OLLAMA_URL")
    if not endpoint:
        return result
    # Only numerical aggregates for known feeds are sent. Never forward raw payloads.
    prompt = ("You are a data quality investigator. Compare the feeds below. "
              "Explain one likely cause as a hypothesis, cite counts, and propose "
              "a check. Do not claim to have taken action. Use at most 70 words. "
              "Drift is KS distance for weight, threshold 0.30. ML excludes rule failures. "
              + json.dumps({s: {k:v for k,v in f.items() if k != 'example'}
                            for s,f in feeds.items()}))
    data = json.dumps(dict(model=os.getenv("OLLAMA_MODEL", "llama3.2"),
                           prompt=prompt, stream=False, options={"temperature":0})).encode()
    try:
        req = urllib.request.Request(endpoint.rstrip("/") + "/api/generate", data,
                                     {"Content-Type":"application/json"})
        with opener(req, timeout=30) as response:
            answer = json.load(response)["response"]
            if isinstance(answer, str) and answer.strip():
                result["model"] = answer.strip()
    except (OSError, ValueError, KeyError, TypeError):
        pass
    if not result["model"]:
        result["warning"] = "Ollama unavailable. Showing local findings."
    return result
