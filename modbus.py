import json
import time
import threading
import random
import sys
from typing import Dict, Any, List, Tuple
import multiprocessing as mp
from pymodbus.server import StartTcpServer
from pymodbus.datastore import (
    ModbusDeviceContext,
    ModbusServerContext,
    ModbusSequentialDataBlock,
)

FC_COIL = 1
FC_HR = 3

TYPE_TO_FC = {
    "coil": FC_COIL,
    "hr": FC_HR,
}


def _safe_int(x, default=0):
    try:
        return int(x)
    except Exception:
        return default


def _calc_needed_sizes(station_cfg: Dict[str, Any]) -> Dict[str, int]:
    """
    计算该站点需要的数据区长度，确保 setValues 不会越界
    """
    need = {"coil": 1, "hr": 1, "di": 1, "ir": 1}
    for v in station_cfg.get("variables", []):
        t = v.get("type")
        if t not in ("coil", "hr"):
            continue
        addr = _safe_int(v.get("addr"), 0)
        ln = max(1, _safe_int(v.get("len"), 1))
        need[t] = max(need[t], addr + ln + 1)
    return need


def _make_device_context(need_sizes: Dict[str, int]) -> ModbusDeviceContext:
    # 这里用 SequentialDataBlock，地址从 0 开始
    return ModbusDeviceContext(
        di=ModbusSequentialDataBlock(0, [0] * need_sizes["di"]),
        co=ModbusSequentialDataBlock(0, [0] * need_sizes["coil"]),
        ir=ModbusSequentialDataBlock(0, [0] * need_sizes["ir"]),
        hr=ModbusSequentialDataBlock(0, [0] * need_sizes["hr"]),
    )


def _build_write_blocks(variables: List[Dict[str, Any]]) -> List[Tuple[int, int, int, Dict[str, Any]]]:
    """
    把变量表转换为写块：
    返回 (fc, addr, len, gen_cfg)
    """
    blocks = []
    for v in variables:
        t = v.get("type")
        if t not in TYPE_TO_FC:
            continue
        fc = TYPE_TO_FC[t]
        addr = _safe_int(v.get("addr"), 0)
        ln = max(1, _safe_int(v.get("len"), 1))
        gen_cfg = v.get("gen", {}) or {}
        blocks.append((fc, addr, ln, gen_cfg))
    # 同 fc 的块按 addr 排序，便于合并连续段
    blocks.sort(key=lambda x: (x[0], x[1]))
    return blocks


def _merge_contiguous(blocks: List[Tuple[int, int, int, Dict[str, Any]]]) -> List[List[Tuple[int, int, int, Dict[str, Any]]]]:
    """
    把同 fc 的连续地址块合并为“组”，组内可一次 setValues 写入（连续地址）。
    注意：gen_cfg 不同也不能真正合并成一个生成器，所以这里是“组”，不是把块融成一个块。
    我们仍按块生成数据，但会拼成一次连续写。
    """
    groups: List[List[Tuple[int, int, int, Dict[str, Any]]]] = []
    cur: List[Tuple[int, int, int, Dict[str, Any]]] = []

    def flush():
        nonlocal cur
        if cur:
            groups.append(cur)
            cur = []

    for b in blocks:
        if not cur:
            cur = [b]
            continue
        (fc0, addr0, ln0, _) = cur[-1]
        (fc1, addr1, ln1, _) = b
        if fc1 == fc0 and addr1 == addr0 + ln0:
            cur.append(b)
        else:
            flush()
            cur = [b]
    flush()
    return groups


class GeneratorState:
    def __init__(self):
        # key: (fc, addr, len) -> last values list
        self.last: Dict[Tuple[int, int, int], List[int]] = {}

    def gen_values(self, key: Tuple[int, int, int], fc: int, ln: int, gen_cfg: Dict[str, Any]) -> List[int]:
        kind = (gen_cfg.get("kind") or "").strip()

        if fc == FC_COIL:
            # coils: 0/1
            if kind == "rand_bool":
                flip_prob = float(gen_cfg.get("flip_prob", 0.1))
                prev = self.last.get(key)
                if not prev:
                    prev = [0] * ln
                out = prev[:]
                for i in range(ln):
                    if random.random() < flip_prob:
                        out[i] = 0 if out[i] else 1
                self.last[key] = out
                return out
            elif kind == "walk_int":
                # 对 coil 也允许 walk：0/1 游走
                prev = self.last.get(key)
                if not prev:
                    start = _safe_int(gen_cfg.get("start"), 0)
                    prev = [1 if start else 0] * ln
                out = prev[:]
                for i in range(ln):
                    # 50% 翻转
                    if random.random() < 0.5:
                        out[i] = 0 if out[i] else 1
                self.last[key] = out
                return out
            else:
                # 默认：纯随机 0/1
                out = [random.randint(0, 1) for _ in range(ln)]
                self.last[key] = out
                return out

        # holding registers: 0~65535
        if kind == "rand_int":
            mn = _safe_int(gen_cfg.get("min"), 0)
            mx = _safe_int(gen_cfg.get("max"), 65535)
            if mn > mx:
                mn, mx = mx, mn
            out = [random.randint(mn, mx) & 0xFFFF for _ in range(ln)]
            self.last[key] = out
            return out

        if kind == "walk_int":
            mn = _safe_int(gen_cfg.get("min"), 0)
            mx = _safe_int(gen_cfg.get("max"), 65535)
            step = max(1, _safe_int(gen_cfg.get("step"), 1))
            if mn > mx:
                mn, mx = mx, mn

            prev = self.last.get(key)
            if not prev:
                start = _safe_int(gen_cfg.get("start"), mn)
                start = max(mn, min(mx, start))
                prev = [start] * ln

            out = prev[:]
            for i in range(ln):
                delta = random.randint(-step, step)
                v = out[i] + delta
                if v < mn:
                    v = mn
                elif v > mx:
                    v = mx
                out[i] = v & 0xFFFF
            self.last[key] = out
            return out

        # 默认：0~100 轻微抖动
        out = [random.randint(0, 100) for _ in range(ln)]
        self.last[key] = out
        return out


def station_worker(context: ModbusServerContext, unit_id: int, period_ms: int, variables: List[Dict[str, Any]]):
    blocks = _build_write_blocks(variables)
    groups = _merge_contiguous(blocks)

    state = GeneratorState()
    sleep_s = max(0.001, period_ms / 1000.0)

    while True:
        try:
            # 每个组是一段连续地址：我们拼成一次 setValues
            for group in groups:
                fc = group[0][0]
                start_addr = group[0][1]

                full_values: List[int] = []
                cur_addr = start_addr

                for (fc2, addr, ln, gen_cfg) in group:
                    # 保证连续
                    if addr != cur_addr or fc2 != fc:
                        # 理论上不应该发生，保险起见分段写
                        if full_values:
                          ret = context[unit_id].setValues(fc, start_addr, full_values)
                          if ret is not None:
                              print(f"[unit {unit_id}] setValues failed: fc={fc}, addr={start_addr}, len={len(full_values)}, ret={ret}")

                        full_values = []
                        start_addr = addr
                        cur_addr = addr

                    key = (fc2, addr, ln)
                    vals = state.gen_values(key, fc2, ln, gen_cfg)
                    full_values.extend(vals)
                    cur_addr += ln

                if full_values:
                  ret = context[unit_id].setValues(fc, start_addr, full_values)
                  if ret is not None:
                      print(f"[unit {unit_id}] setValues failed: fc={fc}, addr={start_addr}, len={len(full_values)}, ret={ret}")


        except Exception as e:
            print(f"[unit {unit_id}] update error: {e}")

        time.sleep(sleep_s)


def run_server(server_cfg: Dict[str, Any]):
    port = _safe_int(server_cfg.get("port"), 505)
    bind = server_cfg.get("bind") or "0.0.0.0"
    stations = server_cfg.get("stations", []) or []

    # 1) 为每个 unit 建 device context
    devices: Dict[int, ModbusDeviceContext] = {}
    for st in stations:
        uid = _safe_int(st.get("unit_id"), 1)
        need = _calc_needed_sizes(st)
        devices[uid] = _make_device_context(need)

    context = ModbusServerContext(devices=devices, single=False)

    # 2) 启动每个 station 的更新线程
    for st in stations:
        uid = _safe_int(st.get("unit_id"), 1)
        period_ms = max(1, _safe_int(st.get("period_ms"), 1000))
        variables = st.get("variables", []) or []
        t = threading.Thread(
            target=station_worker,
            args=(context, uid, period_ms, variables),
            daemon=True
        )
        t.start()

    print(f"[server] start on {bind}:{port}, units={list(devices.keys())}")

    # 3) 启动 modbus server（阻塞）
    StartTcpServer(context=context, address=(bind, port))

def _run_one_server_in_process(server_cfg):
    run_server(server_cfg)   # 复用你已有的 run_server（内部 StartTcpServer 阻塞）

def main():
    if len(sys.argv) < 2:
        print("Usage: python modbus.py config.json")
        sys.exit(1)

    cfg_path = sys.argv[1]
    with open(cfg_path, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    servers = cfg.get("servers", []) or []
    if not servers:
        print("config has no servers")
        sys.exit(1)

    mp.freeze_support()

    procs = []
    for s in servers:
        p = mp.Process(target=_run_one_server_in_process, args=(s,), daemon=True)
        p.start()
        procs.append(p)

    while True:
        time.sleep(3600)

if __name__ == "__main__":
    main()

