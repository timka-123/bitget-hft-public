import json
from collections import defaultdict
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

CPP_FILE = "cpp.jsonl"
PY_FILE = "python.websocket.data"


def make_key(frame):
    return json.dumps(frame["data"][0], sort_keys=True, separators=(",", ":"))


def load_cpp(path):
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            row = json.loads(line)
            rows.append((make_key(row["frame"]), int(row["timestamp_ns"])))
    return rows


def load_py(path):
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            text, timestamp = line.rstrip("\n").rsplit(" ", 1)
            rows.append((make_key(json.loads(text)), int(timestamp)))
    return rows


def index(rows):
    counter = defaultdict(int)
    result = {}
    for key, timestamp in rows:
        result[(key, counter[key])] = timestamp
        counter[key] += 1
    return result


def describe(name, values):
    values = np.asarray(values, dtype=float)
    p = np.percentile(values, [1, 5, 25, 50, 75, 95, 99])
    return (
        f"{name}\n"
        f"  n      = {len(values)}\n"
        f"  mean   = {values.mean():.1f}\n"
        f"  std    = {values.std():.1f}\n"
        f"  min    = {values.min():.1f}\n"
        f"  p1     = {p[0]:.1f}\n"
        f"  p5     = {p[1]:.1f}\n"
        f"  p25    = {p[2]:.1f}\n"
        f"  median = {p[3]:.1f}\n"
        f"  p75    = {p[4]:.1f}\n"
        f"  p95    = {p[5]:.1f}\n"
        f"  p99    = {p[6]:.1f}\n"
        f"  max    = {values.max():.1f}\n"
    )


def main():
    cpp_rows = load_cpp(CPP_FILE)
    py_rows = load_py(PY_FILE)
    cpp = index(cpp_rows)
    py = index(py_rows)

    common = sorted(set(cpp) & set(py), key=lambda k: cpp[k])
    if not common:
        raise SystemExit("Нет общих сообщений: проверь файлы")

    t_cpp = np.array([cpp[k] for k in common], dtype=np.int64)
    t_py = np.array([py[k] for k in common], dtype=np.int64)
    delta_us = (t_py - t_cpp) / 1000.0
    cpp_first = float(np.mean(delta_us > 0) * 100)
    seconds = (t_cpp - t_cpp[0]) / 1e9

    lines = [
        f"Записей в cpp.jsonl:              {len(cpp_rows)}",
        f"Записей в python.websocket.data:  {len(py_rows)}",
        f"Общих сообщений:                  {len(common)}",
        "",
        "delta = t_python - t_cpp, микросекунды",
        "delta > 0: C++ получил сообщение раньше Python",
        f"Доля сообщений, где C++ раньше: {cpp_first:.1f}%",
        "",
        describe("delta, мкс", delta_us),
    ]
    text = "\n".join(lines)
    print(text)
    with open("stats.txt", "w", encoding="utf-8") as f:
        f.write(text)

    low, high = np.percentile(delta_us, [0.5, 99.5])
    fig, axes = plt.subplots(1, 3, figsize=(17, 4.8))

    axes[0].hist(delta_us, bins=60, range=(low, high))
    axes[0].axvline(np.median(delta_us), color="red", label="медиана")
    axes[0].set_title("Распределение delta")
    axes[0].set_xlabel("t_python - t_cpp, мкс")
    axes[0].set_ylabel("число сообщений")
    axes[0].legend()

    axes[1].plot(seconds, delta_us, ".", markersize=3)
    axes[1].set_ylim(low, high)
    axes[1].set_title("delta по времени")
    axes[1].set_xlabel("секунды от начала")
    axes[1].set_ylabel("мкс")

    sorted_delta = np.sort(delta_us)
    axes[2].plot(sorted_delta, np.arange(1, len(sorted_delta) + 1) / len(sorted_delta))
    axes[2].set_xlim(low, high)
    axes[2].set_title("Функция распределения")
    axes[2].set_xlabel("мкс")
    axes[2].set_ylabel("доля")

    plt.tight_layout()
    plt.savefig("results.png", dpi=150)


if __name__ == "__main__":
    main()
