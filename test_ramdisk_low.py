# -*- coding: utf-8 -*-
"""ramdisk 低水位兜底规则实测（原设计 a 补充）：
a. HDD 单频道 >= 100 片 → 攒 180s 批量转移
b. HDD 单频道 <  100 片 → 发现一个转移一个
a 补充. ramdisk 剩余 < 100MB → 无视批量时限立即转移（本次验证的规则）

方法：真跑 transfer_loop 线程，fake 一个 100 片存量的频道 + ramdisk 目录里
5 个"已就绪"分片（两轮轮询大小一致）。先在"盘很空"下验证批量时限生效（不搬），
再把剩余空间 patch 成 50MB 验证兜底立即搬。全程不碰真实 DB（db_insert_many 打桩）。
"""
import io
import os
import sys
import shutil
import tempfile
import threading
import time
import types

sys.stdout = io.StringIO()          # 捕获 latetv 模块导入期与线程的 print
import latetv
buf = sys.stdout
sys.stdout = sys.__stdout__
print('latetv 模块导入 OK')

PASS = []
FAIL = []


def check(name, cond, detail=''):
    (PASS if cond else FAIL).append(name)
    print(f'{"[PASS]" if cond else "[FAIL]"} {name} {detail}')


def make_state(wdir, hdd_dir):
    """最小可用的频道状态桩：transfer_loop / transfer_one 用到的字段"""
    st = types.SimpleNamespace(
        channel=901, name='低水位测试', hdd_dir=hdd_dir,
        lock=threading.Lock(),
        ids=list(range(1, 101)),          # HDD 存量 100 片 = 进入批量模式
        fn={i: f'{i}.ts' for i in range(1, 101)},
        epoch_cap=0, wrap_quarantine={}, transfer_count=0,
        last_prod_ts=time.time(),
    )
    st.watch_dir = lambda: wdir
    return st


def seed_ramdisk(wdir, n=5, start=101):
    """n 个已写完的分片（大小稳定，两轮轮询后即视为就绪）"""
    for i in range(start, start + n):
        with open(os.path.join(wdir, f'{i}.ts'), 'wb') as f:
            f.write(b'x' * (1024 * 1024 + i))     # ~1MB


class FakeDisk:
    """patch shutil.disk_usage：只对 RAMDISK_ROOT 生效，其余走真盘"""
    def __init__(self, ramdisk_free_bytes):
        self.ramdisk_free = ramdisk_free_bytes
        self._orig = shutil.disk_usage

    def __call__(self, path):
        rp = os.path.normcase(os.path.abspath(latetv.RAMDISK_ROOT))
        pp = os.path.normcase(os.path.abspath(path or '.'))
        if pp.startswith(rp):
            return types.SimpleNamespace(free=self.ramdisk_free, total=2 * 1024**3, used=0)
        return self._orig(path)


def run_loop(seconds):
    latetv.exit_flag = False
    t = threading.Thread(target=latetv.transfer_loop, daemon=True)
    t.start()
    time.sleep(seconds)
    latetv.exit_flag = True
    t.join(timeout=10)


def main():
    base = tempfile.mkdtemp(prefix='latetv_lowwater_')
    wdir = os.path.join(base, 'fhwstemp')
    hdd = os.path.join(base, 'hdd_cache', 'ch901')
    os.makedirs(wdir)
    os.makedirs(hdd)
    latetv.RAMDISK_ROOT = wdir                    # 指向临时目录
    latetv.db_insert_many = lambda *a, **k: None  # 不碰真实 DB
    latetv.states = {'ch901': make_state(wdir, hdd)}

    seed_ramdisk(wdir)
    fake = FakeDisk(10 * 1024**3)                 # 先给 10GB 空闲
    shutil.disk_usage = fake

    # ---- 阶段 A：盘很空 + HDD>=100 + 分片不到 180s → 批量时限生效，不搬 ----
    out = io.StringIO()
    sys.stdout = out
    run_loop(7)                                   # 约 2~3 轮轮询，足以构成"就绪"判定
    sys.stdout = sys.__stdout__
    left = [f for f in os.listdir(wdir) if f.endswith('.ts')]
    check('阶段A 批量时限生效（盘空时不搬，等满 180s）', len(left) == 5,
          f'ramdisk 剩 {len(left)} 片（预期 5）')
    check('阶段A 无兜底日志', '立即转移' not in out.getvalue())

    # ---- 阶段 B：剩余空间 patch 成 50MB < 100MB → 立即转移 ----
    fake.ramdisk_free = 50 * 1024 * 1024
    out = io.StringIO()
    sys.stdout = out
    run_loop(8)                                   # 低水位当轮就该搬走
    sys.stdout = sys.__stdout__
    left = [f for f in os.listdir(wdir) if f.endswith('.ts')]
    moved = [f for f in os.listdir(hdd) if f.endswith('.ts')]
    check('阶段B 低水位立即转移（ramdisk 清空）', len(left) == 0,
          f'ramdisk 剩 {len(left)} 片')
    check('阶段B 5 片全部落盘 HDD', len(moved) == 5, f'hdd {len(moved)} 片')
    check('阶段B 打出兜底日志', '立即转移' in out.getvalue(),
          repr([l for l in out.getvalue().splitlines() if '搬运' in l][:1]))
    check('阶段B 入库计数同步（ids 105 个）',
          len(latetv.states['ch901'].ids) == 105,
          f'ids={len(latetv.states["ch901"].ids)}')

    shutil.disk_usage = fake._orig                # 还原真盘
    shutil.rmtree(base, ignore_errors=True)

    print(f'\n==== 结果: {len(PASS)} 过 / {len(FAIL)} 败 ====')
    if FAIL:
        print('失败项:', FAIL)
        sys.exit(1)


if __name__ == '__main__':
    main()
