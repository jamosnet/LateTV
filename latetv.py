# -*- coding: utf-8 -*-
"""
LateTV —— 预录式长缓存直播回看代理
（程序版本号唯一来源 = 下方 APP_VERSION，与 GitHub Release tag 对应；
架构定稿文档 design-flow.html 存档于 参考素材/，其自身版本号与程序无关）：
  预录调度器(recordWindows 时间窗) → N_m3u8DL-RE(limit=窗口剩余时长，优雅自退)
  → ramdisk 中转区(每频道一目录) → 搬运线程(2.5s轮询，完整分片双条件)
  → HDD 每频道扁平目录(分片名=源m3u8 media sequence，零改名) → Flask m3u8/ts
  索引：sqlite 单表(搬运/清理时写) + 启动扫盘 + 每10分钟对账 + 404即时修正
  清理：两条规则互不掺和——有人看(120s内有请求)：只删播放头之前、留缓冲，看完即删；
        无人看：keepHours 折算分片数上限，从头部删最旧（点播中放弃该规则，播放本身就在持续删除）
  回绕：新分片 id < 当前最小 id → 立即删除该频道全部旧分片并重置播放头(无论是否在播放)
  播放：从最旧分片开播、每次下发 TS_NUM_PER_REQUEST(=5) 个、浮点播放头（按
        TD-M3U8_PACE_LEAD 常数节奏推进，余量记账不丢，供给恒快于消耗，
        单次推进上限 K 片防离散请求跳边缘）、追上录制边缘贴边等待画面停住不重录
"""
from flask import Flask, render_template, request, redirect, url_for, Response, send_from_directory, flash
import json
import gzip
import io
import math
import os
import sys
import threading
import requests
import time
from datetime import datetime, timedelta
from collections import deque
from urllib.parse import quote, urljoin
import re
import random
from werkzeug.routing import BaseConverter
import psutil
import signal
import subprocess
import traceback
import shutil
import shlex
import sqlite3
import bisect
import socket
from functools import wraps

from requests.packages.urllib3.exceptions import InsecureRequestWarning

# 禁用不安全请求警告
requests.packages.urllib3.disable_warnings(InsecureRequestWarning)

def get_real_startup_directory():
    # 真实启动目录：Nuitka onefile 下 __file__ 在解压临时目录，argv[0] 才是 exe 实际位置；
    # 配置 json、templates、static 都跟随 exe 目录，便于用户直接改配置和界面
    script_directory = os.path.dirname(os.path.abspath(__file__))
    argv_directory = os.path.dirname(os.path.abspath(sys.argv[0]))
    frozen_directory = getattr(sys, '_MEIPASS', None)
    return frozen_directory or argv_directory or script_directory


startup_directory = get_real_startup_directory()

app = Flask(__name__,
            template_folder=os.path.join(startup_directory, 'templates'),
            static_folder=os.path.join(startup_directory, 'static'))
app.secret_key = os.urandom(24)  # flash 提示用（仅会话签名，与业务无关）

# ---- 文本响应 gzip 压缩（标准库实现，不加第三方依赖）----
# 首页 HTML 渲染出来 182KB，压缩后 ~13KB，老机器局域网传输明显提速。
# 只压文本类；ts/mp4 等二进制经 send_file 走 direct_passthrough 天然跳过，
# 已压缩内容（Content-Encoding 已存在）与小于阈值的不压。
GZIP_MIMES = {'text/html', 'text/css', 'application/javascript',
              'application/json', 'image/svg+xml', 'text/plain'}
GZIP_MIN_SIZE = 500              # 小于该字节数不压（压了更亏）


@app.after_request
def gzip_response(resp):
    if 'gzip' not in request.headers.get('Accept-Encoding', '').lower() \
            or resp.direct_passthrough or not (200 <= resp.status_code < 300):
        return resp
    if (resp.mimetype or '').split(';')[0].strip() not in GZIP_MIMES \
            or resp.headers.get('Content-Encoding'):
        return resp
    data = resp.get_data()
    if len(data) < GZIP_MIN_SIZE:
        return resp
    buf = io.BytesIO()
    with gzip.GzipFile(mode='wb', fileobj=buf, compresslevel=6, mtime=0) as f:
        f.write(data)
    gz = buf.getvalue()
    if len(gz) >= len(data):     # 压不动（已压缩内容）就原样返回
        return resp
    resp.set_data(gz)
    resp.headers['Content-Encoding'] = 'gzip'
    resp.headers['Content-Length'] = str(len(gz))
    resp.headers.add('Vary', 'Accept-Encoding')
    return resp

# 数据目录：Windows 不设环境变量 → 默认=程序目录（zip 解压即用，配置/缓存/导出全在
# 程序旁，一切可见可改，行为与历史版本完全一致）；容器设 LATETV_DATA_DIR=/data——
# 程序在镜像里，卷只挂数据目录（业界标准形态），升级镜像自动换新代码、数据不动
DATA_DIR = os.environ.get('LATETV_DATA_DIR') or startup_directory


def data_path(p):
    """数据文件路径解析：相对路径落数据目录（json/db/缓存/导出）；绝对路径原样"""
    return p if os.path.isabs(p) else os.path.join(DATA_DIR, p)


DATA_FILE = data_path('tasks.json')
CONFIG_FILE = data_path('latetv.json')
DB_FILE = data_path('segments.db')

APP_VERSION = 'v0.1.7'            # 与 GitHub Release tag 对应，发版打标签时同步更新


@app.context_processor
def _inject_version():
    """所有模板自动拿到 APP_VERSION（页脚展示，单一来源）"""
    return {'APP_VERSION': APP_VERSION}

# ===== 全局配置（在 __main__ 中从配置文件覆盖）=====
PROXY_PORT = 8000
M3U8DL_EXE = 'N_m3u8DL-RE.exe' if os.name == 'nt' else 'N_m3u8DL-RE'   # Linux/容器用官方 linux 构建（PATH 可达）
M3U8DL_EXTRA_PARAM = ''
M3U8DL_PROCESS_TIMEOUT = 650
DOWNLOAD_FORCE = False            # 旧方案遗留，新方案不使用（保留键位兼容）
RAMDISK_ROOT = 'fhwstemp'         # ramdisk 中转根目录（下载器 tmp-dir），相对路径按数据目录解析
HDD_ROOT = 'hdd_cache'            # HDD 缓存根目录（每频道一个子目录 ch{频道号}），相对数据目录
SAVE_DIR = 'fhwszw'               # 下载器 save-dir（成品目录，直播录制中途只写 tmp-dir）
TRANSFER_INTERVAL = 2.5           # ramdisk→HDD 搬运轮询间隔（秒）
TRANSFER_WARN_MB = 300            # ramdisk 水位警戒线（MB）
TRANSFER_CRITICAL_MB = 800        # ramdisk 水位危险线（MB）
WATCH_INTERVAL = 120              # 多少秒无点播请求 = 不在播放（期间该频道跳过清理）
PLAY_BUFF_KEEP = 10               # 点播中删除播放头之前分片时，播放头前保留的缓冲片数（v4 同款）
CLEANUP_INTERVAL = 10             # 清理巡检间隔（秒）
RECONCILE_INTERVAL = 600          # 索引对账间隔（秒）
THREAD_COUNT_DEFAULT = 4          # 单频道下载进程线程数默认值
KEEP_HOURS_DEFAULT = 4            # 单频道 HDD 保留时长默认值（小时）
FREE_MIN_GB = 5                   # HDD 卷空闲绝对值下限 GB（兜底收缩触发线，低于则删最旧）
                                  # 用绝对 GB 不用百分比：4T/16T 大盘百分比天然很低（100G 在 16T 上
                                  # 才 0.6%），百分比线会误伤；绝对量才是"还能装多少"的真实度量
MAX_RECORD_PROCS = 6              # 全局录制并发上限：同时最多 N 个下载器进程，其余频道本轮不起录
                                  # 不排队——窗口过了自然放弃，窗口还剩几分钟则起录剩余时长
slot_lock = threading.Lock()      # 槽位锁：把"数槽位→起进程"变成原子动作。各频道线程在窗口
                                  # 整点同时对齐醒来，若数槽和起进程之间隔着取流网络请求，
                                  # 大家都会数到"没满"然后各自起录（实测 6 上限跑出 9 个）
TRANSFER_BATCH_HDD_MIN = 100      # HDD 单频道分片达到该数后进入批量模式（低于该数逐片快转）
TRANSFER_BATCH_AGE_SEC = 180      # 批量模式：ramdisk 最老就绪分片超过该秒数才整批转移（默认凑 3 分钟）
RAMDISK_MIN_FREE_MB = 100         # 批量兜底：ramdisk 剩余低于该值立即转移（原设计 a 补充，1G 盘按此永不写满）
SHRINK_RESERVE = 60               # 兜底收缩时每频道至少保留的最新片数（均匀降级，不清空任何频道）
STUCK_KILL_SEC = 40               # 卡住检测：N 秒无新文件
STUCK_KILL_MIN_ELAPSED = 90       # 卡住检测：进程至少运行 N 秒后才判卡
PROC_CACHE_INTERVAL = 2           # 下载器进程表缓存刷新间隔（秒）：全程序共享一次扫描结果
TS_NUM_PER_REQUEST = 5            # 直播清单每次下发的分片数：决定播放缓冲上限（5×5s=25s，
                                  # 低于 hls.js maxBufferLength 30s，即缓冲封顶约 25s）。
                                  # 供给节奏由 M3U8_PACE_LEAD 保证恒快于消耗，此值只影响
                                  # 缓冲上限与抗抖动余量，不参与防卡顿
M3U8_PACE_LEAD = 0.5              # 播放头推进提前量（秒）：推进周期 = TD - 该值。供给速率
                                  # 1/(TD-LEAD) 片/秒 > 消耗速率 1/真实片长（协议保证真实片长≤TD），
                                  # 缓冲只涨不跌。若个别频道仍缓慢失血可调大（1.0=供给
                                  # 1片/(TD-1)秒），贴边等待兜底防越过
WRAP_GAP = 100                    # 回绕判定阈值：新 id 比当前最小 id 小超过该值才算疑似重置（防个别乱序误判）
WRAP_CONFIRM_COUNT = 200          # 回绕确认阈值：隔离区攒满该数量才真删（广告 id 波动≈10分钟产出内攒不满；真回绕会持续增长必超）
QUICK_FAIL_SEC = 60               # 起录后不足该秒数即退出 = 快速失败（源站故障特征），触发退避
BACKOFF_BASE_SEC = 15             # 连续快速失败退避基数（秒），按 2^n 指数递增
BACKOFF_MAX_SEC = 300             # 连续快速失败退避上限（秒）

exit_flag = False  # Ctrl+C 关闭
PROGRAM_START_TS = time.time()  # 程序启动时刻（界面显示运行时长用）

# HLS 播放请求日志：仅存内存（调试日志，不落盘），最近 800 条循环覆盖
# 重复事件（停在边缘/缓存空）按频道节流，30s 才记一条
HLS_LOG = deque(maxlen=800)
hls_log_lock = threading.Lock()
_hls_throttle = {}                # key -> 上次记录时刻（节流用）


def hls_log_write(msg, key=None, min_interval=0):
    line = f'{ymd()} {msg}'
    with hls_log_lock:
        if key:
            now = time.time()
            if now - _hls_throttle.get(key, 0) < min_interval:
                return
            _hls_throttle[key] = now
        HLS_LOG.append(line)


# ================= 通用工具 =================

def ymd():
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())


def timing_decorator(message):
    def decorator(f):
        @wraps(f)
        def wrapper(*args, **kwargs):
            start_time = time.time()
            result = f(*args, **kwargs)
            execution_time = time.time() - start_time
            print(f"{message}: {f.__name__} 执行时间: {execution_time:.4f}秒")
            return result
        return wrapper
    return decorator


@app.template_filter('url_encode')
def url_encode(s):
    return quote(s)


@app.template_filter('timestamp_to_datetime')
def timestamp_to_datetime(timestamp):
    return datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S') if timestamp and timestamp > 0 and len(str(int(timestamp))) == 10 else timestamp


def sleep_intervals(total_sec):
    """可中断的休眠：分小片睡眠，便于及时响应退出"""
    end = time.time() + total_sec
    while time.time() < end:
        if exit_flag:
            return
        time.sleep(min(0.5, max(0.05, end - time.time())))


# ================= 任务配置读写 =================

def atomic_write_json(path, data):
    """原子写 json：先写临时文件并 fsync，再 os.replace 顶替。
    任何时刻被杀/断电，json 要么是旧的完整版要么是新的完整版，绝不出现半截文件（修复老 exe 版配置损坏根因）。
    每次成功写之前，把当前好文件备份为 .bak，损坏时可回退。"""
    tmp, bak = path + '.tmp', path + '.bak'
    if os.path.exists(path):
        try:
            shutil.copyfile(path, bak)
        except Exception as e:
            print(f'配置备份失败(忽略): {e}')
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=4)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _load_json_with_bak(path):
    """读 json；文件损坏时回退 .bak 并大声报错，而不是让路由炸掉或拿空数据回写"""
    try:
        with open(path, 'r', encoding='utf-8-sig') as file:   # sig 兼容带 BOM 的文件（Win7 记事本保存的 json）
            return json.load(file)
    except json.JSONDecodeError as e:
        bak = path + '.bak'
        print(f'!!! 配置文件 {path} 已损坏({e})，尝试回退 {bak}')
        if os.path.exists(bak):
            try:
                with open(bak, 'r', encoding='utf-8-sig') as file:   # 同上，兼容 BOM
                    data = json.load(file)
                print(f'已从 {bak} 恢复')
                return data
            except Exception:
                pass
        print(f'!!! {bak} 也不可用，返回空配置')
        return {}
    except FileNotFoundError:
        return {}


def load_tasks():
    return _load_json_with_bak(DATA_FILE)


def save_tasks(tasks):
    atomic_write_json(DATA_FILE, tasks)


def is_channel_unique(tasks, channel, exclude_key=None):
    """频道号查重：exclude_key=编辑时按原频道名（字典键）排除自己，改名/改号都不误判；
    新增时传 None，任何同号条目都判重"""
    for key, task in tasks.items():
        if task['channel'] == channel and key != exclude_key:
            return False
    return True


def load_config(file_path):
    """latetv.json 读取；损坏时回退 .bak，仍不可用则给空配置（用代码内置默认值起服务）"""
    return _load_json_with_bak(file_path)


# ================= 预录时间窗 =================

def parse_windows(record_windows):
    """'6:15-7:10, 12:00-12:40' -> [(375,430),(720,760)]（分钟数）；支持跨零点(start>end)"""
    windows = []
    if not record_windows:
        return windows
    for part in str(record_windows).split(','):
        part = part.strip()
        if '-' not in part:
            continue
        try:
            a, b = part.split('-')
            ah, am = a.strip().split(':')
            bh, bm = b.strip().split(':')
            windows.append((int(ah) * 60 + int(am), int(bh) * 60 + int(bm)))
        except Exception:
            print(f'窗口配置无法解析: "{part}"', ymd())
    return windows


def window_state(windows):
    """返回 (是否在窗口内, 距窗口结束剩余秒数)；支持跨零点"""
    now = datetime.now()
    cur = now.hour * 60 + now.minute + now.second / 60.0
    in_win = False
    remaining = 0.0
    for s, e in windows:
        if s <= e:
            if s <= cur < e:
                in_win = True
                remaining = max(remaining, (e - cur) * 60)
        else:  # 跨零点：区间 [s, e+1440)
            c2 = cur if cur >= s else cur + 1440
            if s <= c2 < e + 1440:
                in_win = True
                remaining = max(remaining, (e + 1440 - c2) * 60)
    return in_win, remaining


# ================= sqlite 段索引（单表账本）=================

db_conn = None
db_lock = threading.Lock()


def db_init():
    global db_conn
    db_conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    # WAL 模式：读写不再互斥（搬运写库时网页查询不用排队，外部工具也能连库）；
    # synchronous=NORMAL：提交不逐次强制刷盘，断电最多丢最后几秒账目，
    # 而账本随时能从磁盘文件重建，无实际风险
    db_conn.execute('PRAGMA journal_mode=WAL')
    db_conn.execute('PRAGMA synchronous=NORMAL')
    db_conn.execute('''CREATE TABLE IF NOT EXISTS segments(
        channel INTEGER,
        fname   TEXT,
        size    INTEGER,
        mtime   REAL,
        moved_at TEXT,
        PRIMARY KEY(channel, fname))''')
    db_conn.execute('''CREATE TABLE IF NOT EXISTS meta(
        k TEXT PRIMARY KEY,
        v TEXT)''')
    db_conn.commit()


def db_meta_get(key):
    with db_lock:
        row = db_conn.execute('SELECT v FROM meta WHERE k=?', (key,)).fetchone()
    return row[0] if row else None


def db_meta_set(key, value):
    with db_lock:
        db_conn.execute('INSERT OR REPLACE INTO meta VALUES(?,?)', (key, str(value)))
        db_conn.commit()


def db_meta_del(key):
    with db_lock:
        db_conn.execute('DELETE FROM meta WHERE k=?', (key,))
        db_conn.commit()


def db_insert(channel, fname, size, mtime):
    with db_lock:
        db_conn.execute('INSERT OR REPLACE INTO segments VALUES(?,?,?,?,?)',
                        (channel, fname, size, mtime, ymd()))
        db_conn.commit()


def db_insert_many(channel, rows):
    """一批分片一次提交入账（代替逐行提交：每行一次 fsync 在繁忙 HDD 上
    会把 db_lock 占满，网页查询全部排队）。行格式 (fname, size, mtime)。"""
    if not rows:
        return
    with db_lock:
        db_conn.executemany('INSERT OR REPLACE INTO segments VALUES(?,?,?,?,?)',
                            [(channel, f, s, m, ymd()) for f, s, m in rows])
        db_conn.commit()


def db_delete(channel, fnames):
    if not fnames:
        return
    with db_lock:
        db_conn.executemany('DELETE FROM segments WHERE channel=? AND fname=?',
                            [(channel, f) for f in fnames])
        db_conn.commit()


def db_delete_channel(channel):
    with db_lock:
        db_conn.execute('DELETE FROM segments WHERE channel=?', (channel,))
        db_conn.commit()


def db_rename_channel(old, new):
    """改号迁移：分片行与 epoch 元数据整体过户到新频道号（调用前须通过录制中/新号冲突两道闸门）"""
    with db_lock:
        db_conn.execute('UPDATE segments SET channel=? WHERE channel=?', (new, old))
        row = db_conn.execute('SELECT v FROM meta WHERE k=?', (f'epoch_cap:{old}',)).fetchone()
        if row:   # 回绕纪元上限跟着走，防新号沿用旧纪元判定错乱
            db_conn.execute('INSERT OR REPLACE INTO meta VALUES(?,?)', (f'epoch_cap:{new}', row[0]))
            db_conn.execute('DELETE FROM meta WHERE k=?', (f'epoch_cap:{old}',))
        db_conn.commit()


def db_fnames(channel):
    with db_lock:
        rows = db_conn.execute('SELECT fname FROM segments WHERE channel=?', (channel,)).fetchall()
    return {r[0] for r in rows}


# ================= 频道状态（核心数据结构）=================

class ChannelState:
    """每频道一个实例：ordered[] 按 id 升序（唯一排序规则），播放头记 seq 值"""

    def __init__(self, name, task_info):
        self.name = name
        self.task = dict(task_info)
        self.channel = int(task_info['channel'])
        self.TARGETDURATION = int(task_info.get('TARGETDURATION') or 3)
        self.keep_hours = float(task_info.get('keepHours') or KEEP_HOURS_DEFAULT)
        self.thread_count = int(task_info.get('threadCount') or THREAD_COUNT_DEFAULT)
        self.recordWindows = task_info.get('recordWindows', '')
        self.windows = parse_windows(self.recordWindows)
        # 分片 id 是否 +1 连续（序号命名源=是；时间戳命名源如 20261211223524.ts=否）
        # 是：下发 m3u8 时缓存断档处自动插 DISCONTINUITY（防 vlc 卡顿）
        # 否：不打该标签（时间戳名 +1 检查必然处处断档，打了反而播不了，PTS 本身连续）
        self.id_lianxu = task_info.get('idLianxu', 'yes') != 'no'
        self.hdd_dir = os.path.join(HDD_ROOT, f'ch{self.channel}')
        self.ramdisk_base = os.path.join(RAMDISK_ROOT, f'fhws_{self.channel}_')
        # 运行时状态
        self.lock = threading.Lock()
        self.ids = []           # 已入库分片 id，升序（ordered 的实体）
        self.fn = {}            # id -> 文件名
        self.anchor_seq = 0     # 播放锚点分片 id（0=未开播/被重置）
        self.anchor_stamp = 0.0
        self.anchor_pos = 0.0   # 浮点播放头（分片单位）：按真实时间连续推进，不舍位丢余量
        self.playhead_seq = 0   # 最后已下发 seq
        self.reqStamp = 0.0     # 最后点播请求时间（m3u8/ts 均刷新）
        self.m3u8_content = ''
        self.proc_started = 0.0  # 录制进程启动时间（0=未知/未运行）
        self.proc_limit = 0      # 录制进程的 --live-record-limit（秒）
        self.epoch_cap = 0       # 回绕纪元上限：id >= 该值的分片都是旧纪元残留，拒绝入库
        self.transfer_count = 0
        self.last_prod_ts = time.time()   # 最近一次确认下载器在产出的时刻（搬运线 sighting / CPU 增量）
        self.last_cpu_total = None        # 上次采样的下载器 CPU 时间（判活用）
        self.fail_count = 0               # 连续快速失败次数（起录后很快退出），用于退避
        self.last_launch_ts = 0.0         # 最近一次起录时刻（0=从未起录，不参与退避判定）
        self.wrap_quarantine = {}         # 疑似回绕隔离区：fid -> fname（未入库、不服务、不删旧分片）
        self.last_slot_log = 0.0          # 并发槽位让位日志的节流时间戳
        self.start_after_ts = 0.0         # 本窗口首次起录的抖动截止时刻（错峰起录）
        self.prev_in_win = False          # 上一轮循环的窗口状态（用于检测新窗口开始）
        self.window_end_log_ts = 0.0      # "窗口已结束等收尾"节流日志的时间戳
        self.wrap_quarantine_dir = os.path.join(HDD_ROOT, f'quarantine_ch{self.channel}')
        try:
            os.makedirs(self.hdd_dir, exist_ok=True)
        except Exception as e:
            print(f'[初始化] HDD 目录创建失败 {self.hdd_dir}: {e}（请检查配置 HDD_DIR）', ymd())

    # ---- 模板兼容属性（index.html 使用 env.xxx）----
    @property
    def ts_count(self):
        return len(self.ids)

    @property
    def CACHETSCOUNT(self):
        return self.max_segments()

    # ---- 基本派生 ----
    def td(self):
        """生效片长：TARGETDURATION=-1（实测未成功）时退回 3，保证清单/容量计算始终合法"""
        return self.TARGETDURATION if self.TARGETDURATION > 0 else 3

    def max_segments(self):
        """keepHours 折算的分片数上限（用生效片长：-1 探测期间退 3，实测后即真实值）"""
        return max(10, int(self.keep_hours * 3600 / self.td()))

    def watched(self):
        return (time.time() - self.reqStamp) < WATCH_INTERVAL

    def watch_dir(self):
        """ramdisk 中转目录：0____ 优先，其次 fhws_{channel}_ 下第一个 0* 子目录"""
        exact = os.path.join(self.ramdisk_base, '0____')
        if os.path.isdir(exact):
            return exact
        if os.path.isdir(self.ramdisk_base):
            try:
                subs = [d for d in os.listdir(self.ramdisk_base)
                        if d.startswith('0') and os.path.isdir(os.path.join(self.ramdisk_base, d))]
                if subs:
                    return os.path.join(self.ramdisk_base, subs[0])
            except OSError:
                pass
        return exact

    def scan_disk(self):
        """锁外扫盘 + 回绕自愈（磁盘 IO 全部在此，HDD 几千分片可能耗时几十秒）。

        此函数绝不持 state.lock——对账线程持锁扫盘会堵死同频道全部 m3u8 请求
        （2026-12-22 00:46 实锤：generate_m3u8 等锁 33.8s > hls.js 10s 超时 →
        播放器 fatal 停播）。返回 (pairs, healed)：pairs=[(id, 文件名)] 升序，
        healed=本轮是否发生回绕自愈删除。

        含回绕自愈：程序崩溃可能打断回绕清理，磁盘上残留新旧两个纪元的
        分片（旧=大 id+旧 mtime；新=小 id+新 mtime）。若只按 id 排序吸收，
        最小 id 会变成新纪元的小 id，运行中的回绕检测（新 id < 当前最小 id）
        永远不再触发，污染无法自愈。自愈规则与运行中一致——按 mtime 找到
        最新分片，若其 id 远小于磁盘最大 id（回绕特征），删除全部 id 更大的
        旧纪元残留，播放头归零。
        """
        triples = []
        if os.path.isdir(self.hdd_dir):
            for f in os.listdir(self.hdd_dir):
                if f.endswith('.ts'):
                    m = re.search(r'\d+', f)
                    if m:
                        try:
                            mt = os.stat(os.path.join(self.hdd_dir, f)).st_mtime
                        except OSError:
                            continue
                        triples.append((int(m.group()), f, mt))
        triples.sort()
        healed = False
        if triples:
            # 自愈①：mtime 回绕特征（最新分片的 id 远小于最大 id）
            newest_id, _, _ = max(triples, key=lambda x: x[2])
            max_id = triples[-1][0]
            if newest_id < max_id - WRAP_GAP:
                old = [(i, f) for i, f, _ in triples if i > newest_id]
                for i, f in old:
                    try:
                        os.remove(os.path.join(self.hdd_dir, f))
                    except OSError:
                        pass
                db_delete(self.channel, [f for _, f in old])
                triples = [(i, f, mt) for i, f, mt in triples if i <= newest_id]
                healed = True
                print(f'[回绕] {self.name} ch{self.channel} 自愈：最新分片 id={newest_id} '
                      f'远小于磁盘最大 id={max_id}（源站重置特征），删除旧纪元残留 {len(old)} 片', ymd())
        # 自愈②：持久化的 epoch_cap（运行中检测到回绕后崩溃重启的场景）
        cap = db_meta_get(f'epoch_cap:{self.channel}')
        if cap:
            self.epoch_cap = int(cap)
            residue = [(i, f) for i, f, _ in triples if i >= self.epoch_cap]
            if residue:
                for i, f in residue:
                    try:
                        os.remove(os.path.join(self.hdd_dir, f))
                    except OSError:
                        pass
                db_delete(self.channel, [f for _, f in residue])
                triples = [(i, f, mt) for i, f, mt in triples if i < self.epoch_cap]
                healed = True
        pairs = sorted((i, f) for i, f, _ in triples)
        return pairs, healed

    def apply_disk_pairs(self, pairs, healed):
        """锁内合并扫盘结果（纯内存毫秒级，绝不碰磁盘）。

        合并而非盲替：扫盘期间（几十秒）入库线程可能在加新片、proxy 404
        即时修正可能在删行，整体替换会把扫描开始后的增量抹掉。规则与对账
        语义一致——磁盘有索引无→补；磁盘无索引有→删。删到 anchor_seq 指向
        的片时，下次请求 bisect 不到自然走重开播分支，与旧行为一致。
        """
        disk = dict(pairs)                              # 磁盘事实：id -> 文件名
        gone = [i for i in self.ids if i not in disk]   # 索引有磁盘无 → 删
        if gone:
            gset = set(gone)
            self.ids = [i for i in self.ids if i not in gset]
            for i in gone:
                self.fn.pop(i, None)
        for i in sorted(i for i in disk if i not in self.fn):  # 磁盘有索引无 → 补
            # 扫盘期间被清理线程删掉的片也会走到这里：文件已 os.remove，
            # 索引短暂脏一行，proxy 404 即时修正兜底，下一轮对账自愈
            bisect.insort(self.ids, i)
            self.fn[i] = disk[i]
        if healed:
            self.reset_playback()

    def reset_playback(self):
        """播放头归零：回绕清空/手动清缓存后调用"""
        self.anchor_seq = 0
        self.anchor_stamp = 0.0
        self.playhead_seq = 0
        self.m3u8_content = ''


states = {}    # name -> ChannelState
ts_task = {}   # 模板兼容：name -> {**task, 'env': state}
monitor_threads = {}
monitor_flags = {}
global_threads_started = False


def get_channel_state(channel):
    for state in states.values():
        if state.channel == channel:
            return state
    return None


# ================= 搬运线程（ramdisk → HDD）=================

def transfer_loop():
    print('[搬运] 线程启动', ymd())
    prev_sizes = {}  # channel -> {fname: size}，用于"两次轮询大小一致"判定
    last_wm_log = 0.0
    last_low_log = 0.0   # 低水位兜底日志的节流时间戳
    while not exit_flag:
        try:
            total = 0
            # 批量兜底（原设计 a 补充）：ramdisk 剩余不足 → 本轮跳过批量时限立即转移。
            # 批量正常会凑到 180s 产量（6 频道约 1GB），盘小时必然写满 → 下载器写盘
            # 失败 fail-fast 硬崩（conhost 弹窗）。低水位兜底保证 1G 盘也永不满
            ramdisk_low = False
            try:
                ramdisk_low = shutil.disk_usage(RAMDISK_ROOT).free < RAMDISK_MIN_FREE_MB * 1024 * 1024
            except Exception:
                pass                          # 盘不可访问时按正常批量处理，不阻塞搬运
            if ramdisk_low and time.time() - last_low_log > 60:
                print(f'[搬运] ramdisk 剩余不足 {RAMDISK_MIN_FREE_MB}MB，立即转移不清等待', ymd())
                last_low_log = time.time()
            for state in list(states.values()):
                wdir = state.watch_dir()
                if not os.path.isdir(wdir):
                    prev_sizes.pop(state.channel, None)
                    continue
                cur_sizes = {}
                candidates = []
                seen_any = False
                for fname in os.listdir(wdir):
                    if fname.endswith('.tmp'):   # .tmp 半成品跳过，但说明下载器在产出
                        seen_any = True
                        continue
                    if not fname.endswith('.ts'):
                        continue
                    path = os.path.join(wdir, fname)
                    try:
                        st = os.stat(path)
                    except OSError:
                        continue
                    seen_any = True
                    cur_sizes[fname] = st.st_size
                    total += st.st_size
                    # 完整分片双条件之二：相邻两次轮询大小一致
                    if prev_sizes.get(state.channel, {}).get(fname) == st.st_size:
                        candidates.append((fname, st.st_size, st.st_mtime))
                if seen_any:
                    state.last_prod_ts = time.time()   # 目录里有文件 = 下载器在产出
                prev_sizes[state.channel] = cur_sizes
                # 候选按 id 升序搬运（单窗口内保证 HDD 顺序写入）
                candidates.sort(key=lambda x: int(re.search(r'\d+', x[0]).group()))
                # 批量模式：HDD 分片充足（>= TRANSFER_BATCH_HDD_MIN）时，ramdisk 最老就绪分片
                # 存放超过 TRANSFER_BATCH_AGE_SEC 才整批转移——降低 HDD 频繁小写入；
                # HDD 分片不足时维持逐片快转（保证开播有货）；
                # ramdisk 低水位时无视批量时限立即搬（兜底优先于省盘）
                if candidates and not ramdisk_low and len(state.ids) >= TRANSFER_BATCH_HDD_MIN:
                    oldest = min(mtime for _, _, mtime in candidates)
                    if time.time() - oldest < TRANSFER_BATCH_AGE_SEC:
                        candidates = []   # 未到批量时限，本轮不搬（下轮 2.5s 后再看）
                pending_rows = []     # 本频道本轮的账目行，搬完一次提交
                for fname, size, mtime in candidates:
                    if exit_flag:
                        break
                    transfer_one(state, wdir, fname, size, mtime, pending_rows)
                db_insert_many(state.channel, pending_rows)
            # ramdisk 水位日志（每分钟最多一条）
            if time.time() - last_wm_log > 60:
                mb = total / 1024 / 1024
                level = '危险' if total > TRANSFER_CRITICAL_MB * 1024 * 1024 else \
                        ('警戒' if total > TRANSFER_WARN_MB * 1024 * 1024 else '正常')
                print(f'[搬运] ramdisk 中转占用 {mb:.1f}MB ({level})', ymd())
                last_wm_log = time.time()
        except Exception as e:
            print(f'[搬运] 发生错误: {e}', ymd())
            traceback.print_exc()
        sleep_intervals(TRANSFER_INTERVAL)


def transfer_one(state, wdir, fname, size, mtime, pending):
    """搬一个分片：复制到 HDD 后把账目行挂到 pending，由调用方凑满一批后
    一次提交（db_insert_many）——避免逐行 commit 在繁忙 HDD 上占死 db_lock。"""
    src = os.path.join(wdir, fname)
    m = re.search(r'\d+', fname)
    if not m:
        return
    fid = int(m.group())
    with state.lock:
        cur_min = state.ids[0] if state.ids else None
        dup = fid in state.fn
        cap = state.epoch_cap
    if cap and fid >= cap:
        # 旧纪元残留（回绕后迟到的旧 id 文件），丢弃
        try:
            os.remove(src)
        except OSError:
            pass
        return
    if dup:
        try:
            os.remove(src)
        except OSError:
            pass
        return
    if cur_min is not None and fid < cur_min - WRAP_GAP:
        # 疑似回绕：先隔离（文件搬入隔离目录，未入库、对播放不可见、不动旧分片）。
        # 广告插入的 id 波动也可能变小（用户实测场景），隔离区攒满 WRAP_CONFIRM_COUNT
        # 才确认真回绕；期间只要正常大 id 分片恢复入库，就判误报、静默丢弃隔离区。
        with state.lock:
            if fid in state.wrap_quarantine:
                return  # 已隔离过，重复文件丢弃
            state.wrap_quarantine[fid] = fname
            qcount = len(state.wrap_quarantine)
        qdir = state.wrap_quarantine_dir
        try:
            os.makedirs(qdir, exist_ok=True)
            shutil.move(src, os.path.join(qdir, fname))
        except Exception as e:
            print(f'[回绕] {state.name} {fname} 隔离失败: {e}', ymd())
            with state.lock:
                state.wrap_quarantine.pop(fid, None)
            return
        if qcount == 1 or qcount % 50 == 0:
            print(f'[回绕] {state.name} ch{state.channel} 疑似分片入隔离 '
                  f'{qcount}/{WRAP_CONFIRM_COUNT}（最新 {fname}，id={fid}）', ymd())
        if qcount >= WRAP_CONFIRM_COUNT:
            confirm_wrap(state, cur_min)
        return
    if cur_min is not None and fid < cur_min:
        # 小幅序号回退 = 迟到的旧分片：丢弃文件、不动任何状态
        try:
            os.remove(src)
        except OSError:
            pass
        return
    dest = os.path.join(state.hdd_dir, fname)
    tmp_dest = dest + '.part'
    try:
        shutil.copyfile(src, tmp_dest)
        os.replace(tmp_dest, dest)   # 同卷原子改名，HDD 目录里只会出现完整文件
        os.remove(src)
    except Exception as e:
        print(f'[搬运] {state.name} {fname} 复制失败: {e}', ymd())
        try:
            if os.path.exists(tmp_dest):
                os.remove(tmp_dest)
        except OSError:
            pass
        return
    pending.append((fname, size, mtime))   # 账目行随批提交（见 db_insert_many）
    with state.lock:
        if fid in state.fn:
            return
        bisect.insort(state.ids, fid)
        state.fn[fid] = fname
        state.transfer_count += 1
        n = state.transfer_count
        qfiles = list(state.wrap_quarantine.values())
        state.wrap_quarantine.clear()
    if qfiles:
        # 正常分片恢复入库 = 隔离区是误报（迟到旧片/广告 id 波动），静默丢弃
        print(f'[回绕] {state.name} ch{state.channel} 正常分片恢复入库，'
              f'隔离区 {len(qfiles)} 片判为误报，丢弃', ymd())
        for f in qfiles:
            try:
                os.remove(os.path.join(state.wrap_quarantine_dir, f))
            except OSError:
                pass
    if n % 50 == 1:
        print(f'[搬运] {state.name} ch{state.channel} 累计 {n} 片，最新 {fname} ({size}B)，存量 {len(state.ids)}', ymd())


def confirm_wrap(state, old_min):
    """回绕确认（隔离区攒满 WRAP_CONFIRM_COUNT 才到这里）：
    删旧纪元全部分片 + 播放头归零 + epoch_cap 持久化，再吸收隔离区里的新纪元首批分片"""
    print(f'[回绕] {state.name} ch{state.channel} 隔离区攒满 {WRAP_CONFIRM_COUNT} 片，'
          f'确认源站序号重置（新 id < {old_min}），删除全部旧纪元分片并吸收隔离区', ymd())
    wipe_old_epoch(state, old_min)
    with state.lock:
        qitems = sorted(state.wrap_quarantine.items())
        state.wrap_quarantine.clear()
    admitted = 0
    for fid, fname in qitems:
        src = os.path.join(state.wrap_quarantine_dir, fname)
        dest = os.path.join(state.hdd_dir, fname)
        try:
            if os.path.exists(dest):
                os.remove(src)
            else:
                os.replace(src, dest)
            db_insert(state.channel, fname, os.path.getsize(dest), os.path.getmtime(dest))
            with state.lock:
                if fid not in state.fn:
                    bisect.insort(state.ids, fid)
                    state.fn[fid] = fname
                    admitted += 1
        except Exception as e:
            print(f'[回绕] {state.name} 吸收隔离分片 {fname} 失败: {e}', ymd())
    print(f'[回绕] {state.name} ch{state.channel} 吸收新纪元分片 {admitted} 片，'
          f'当前存量 {len(state.ids)}', ymd())


def wipe_old_epoch(state, old_min):
    """回绕处理：立即删除该频道全部 id >= old_min 的旧分片（无论是否在播放）"""
    print(f'[回绕] {state.name} ch{state.channel} 检测到源站序号重置'
          f'（新 id < 当前最小 id {old_min}），立即删除全部旧分片、播放头归零', ymd())
    with state.lock:
        doomed = [i for i in state.ids if i >= old_min]
        fnames = [state.fn[i] for i in doomed]
        for i in doomed:
            del state.fn[i]
        state.ids = [i for i in state.ids if i < old_min]
        state.epoch_cap = old_min
        db_meta_set(f'epoch_cap:{state.channel}', old_min)   # 持久化：防崩溃重启后旧纪元残留复活
        state.reset_playback()
    db_delete(state.channel, fnames)
    for f in fnames:
        try:
            os.remove(os.path.join(state.hdd_dir, f))
        except OSError:
            pass
    # ramdisk 残留的旧纪元分片一并清掉（新纪元 id < old_min，不受影响）
    try:
        wdir = state.watch_dir()
        for f in os.listdir(wdir):
            if not f.endswith('.ts'):
                continue
            m = re.search(r'\d+', f)
            if m and int(m.group()) >= old_min:
                try:
                    os.remove(os.path.join(wdir, f))
                except OSError:
                    pass
    except OSError:
        pass


# ================= 清理线程（HDD 滚动淘汰）=================

def cleanup_loop():
    print('[清理] 线程启动', ymd())
    _hdd_missing_log = 0.0
    _free_log = 0.0
    while not exit_flag:
        try:
            for state in list(states.values()):
                if state.watched():
                    # 点播中 = 持续删除由播放本身完成：只删播放头之前、留缓冲，
                    # 绝不碰播放头之后的任何分片（v4 语义：看完即删，与下载无关）
                    if not state.anchor_seq:
                        continue
                    deleted = []
                    with state.lock:
                        i = bisect.bisect_left(state.ids, state.anchor_seq)
                        keep_from = max(0, i - PLAY_BUFF_KEEP)
                        for _ in range(keep_from):
                            fid = state.ids[0]
                            fname = state.fn.pop(fid)
                            state.ids.pop(0)
                            deleted.append(fname)
                    if deleted:
                        for fname in deleted:
                            try:
                                os.remove(os.path.join(state.hdd_dir, fname))
                            except OSError:
                                pass
                        db_delete(state.channel, deleted)
                        print(f'[清理] {state.name} 点播中：删除播放头({state.anchor_seq})之前 '
                              f'{len(deleted)} 片，留 {PLAY_BUFF_KEEP} 片缓冲', ymd())
                    continue
                deleted = []
                with state.lock:
                    maxn = state.max_segments()
                    while len(state.ids) > maxn:
                        fid = state.ids[0]
                        fname = state.fn.pop(fid)
                        state.ids.pop(0)
                        deleted.append(fname)
                if deleted:
                    for fname in deleted:
                        try:
                            os.remove(os.path.join(state.hdd_dir, fname))
                        except OSError:
                            pass
                    db_delete(state.channel, deleted)
                    print(f'[清理] {state.name} 删除最旧 {len(deleted)} 个分片'
                          f'（超 keepHours={state.keep_hours}h 上限 {state.max_segments()} 片）', ymd())
            # 兜底收缩：HDD 卷空闲低于 FREE_MIN_GB 绝对下限 → 非点播频道强制删最旧
            # （用绝对 GB 不用百分比：大盘百分比天然低但绝对量充裕，百分比线会误伤）
            try:
                if not os.path.isdir(HDD_ROOT):
                    if time.time() - _hdd_missing_log > 600:
                        print(f'[兜底] HDD_ROOT 不存在: {HDD_ROOT}（请检查配置 HDD_DIR）', ymd())
                        _hdd_missing_log = time.time()
                else:
                    usage = shutil.disk_usage(HDD_ROOT)
                    free_gb = usage.free / (1024 ** 3)
                    if free_gb < FREE_MIN_GB:
                        if time.time() - _free_log > 60:   # 节流：每分钟最多一条
                            print(f'[兜底] HDD 空闲 {free_gb:.1f}GB < {FREE_MIN_GB}GB，强制收缩中', ymd())
                            _free_log = time.time()
                        # 轮转收缩：每轮从每个非点播频道各删 1 片最旧，均匀降级；
                        # 每频道保留最新 SHRINK_RESERVE 片，绝不把任何频道清空；
                        # 回升到目标值即停（目标 = 触发线 + 10GB）
                        stop_gb = FREE_MIN_GB + 10
                        cands = [s for s in list(states.values()) if not s.watched()]
                        removed_by_ch = {}
                        while free_gb < stop_gb:
                            progressed = False
                            for state in cands:
                                if free_gb >= stop_gb:
                                    break
                                with state.lock:
                                    if len(state.ids) <= SHRINK_RESERVE:
                                        continue
                                    fid = state.ids[0]
                                    fname = state.fn.pop(fid)
                                    state.ids.pop(0)
                                try:
                                    os.remove(os.path.join(state.hdd_dir, fname))
                                except OSError:
                                    pass
                                db_delete(state.channel, [fname])
                                removed_by_ch[state.channel] = removed_by_ch.get(state.channel, 0) + 1
                                progressed = True
                                usage = shutil.disk_usage(HDD_ROOT)
                                free_gb = usage.free / (1024 ** 3)
                            if not progressed:
                                break
                        if removed_by_ch:
                            detail = '，'.join(f'ch{ch}删{n}片' for ch, n in removed_by_ch.items())
                            print(f'[兜底] 本轮收缩完成：{detail}，'
                                  f'空闲回升至 {free_gb:.1f}GB'
                                  f'（每频道保留最新 {SHRINK_RESERVE} 片）', ymd())
            except Exception as e:
                print(f'[兜底] 磁盘检查失败: {e}', ymd())
        except Exception as e:
            print(f'[清理] 发生错误: {e}', ymd())
            traceback.print_exc()
        sleep_intervals(CLEANUP_INTERVAL)


# ================= 对账线程（低频一致性保障）=================

def revive_dead_recorders():
    """调度线程健康检查：任务启用中、标志在位，但录制线程已死 → 打日志并重新拉起。

    recorder_loop 只守护下载进程，没有任何东西守护它自己——卡死（阻塞调用不抛
    异常）或静默退出后，该频道永远无人调度，界面却还显示"录制中"。对账线程
    每轮顺带看一眼，死了就补位。线程字典里没有条目的（重建窗口）不补，重建
    自己会拉起。"""
    for name, st in list(states.items()):
        if not st.task.get('enabled', True) or not monitor_flags.get(name):
            continue
        t = monitor_threads.get(name)
        if t is not None and not t.is_alive():
            print(f'[对账] {name} ch{st.channel} 调度线程已死，自动拉起补位', ymd())
            nt = threading.Thread(target=recorder_loop, args=(st,), daemon=True)
            nt.start()
            monitor_threads[name] = nt


def reconcile_loop():
    print('[对账] 线程启动', ymd())
    while not exit_flag:
        sleep_intervals(RECONCILE_INTERVAL)
        if exit_flag:
            break
        try:
            revive_dead_recorders()
            for state in list(states.values()):
                pairs, healed = state.scan_disk()          # 锁外：扫盘+回绕自愈（耗时大头）
                with state.lock:
                    state.apply_disk_pairs(pairs, healed)  # 锁内：毫秒级合并，不堵 m3u8
                disk = {state.fn[i] for i in state.ids}
                rows = db_fnames(state.channel)
                for f in disk - rows:
                    p = os.path.join(state.hdd_dir, f)
                    try:
                        st = os.stat(p)
                        db_insert(state.channel, f, st.st_size, st.st_mtime)
                    except OSError:
                        pass
                stale = rows - disk
                if stale:
                    db_delete(state.channel, list(stale))
                if (disk - rows) or stale:
                    print(f'[对账] {state.name} 磁盘 {len(disk)} 片，索引补 {len(disk - rows)} 删 {len(stale)}', ymd())
            # 清理 SAVE_DIR 意外生成的 mp4（原逻辑迁移，体积大尽早删）
            if os.path.isdir(SAVE_DIR):
                for f in os.listdir(SAVE_DIR):
                    if f.endswith('.mp4'):
                        try:
                            os.remove(os.path.join(SAVE_DIR, f))
                        except OSError:
                            pass
        except Exception as e:
            print(f'[对账] 发生错误: {e}', ymd())
            traceback.print_exc()


# ================= 录制线程（每频道一个：预录调度 + 进程守护）=================

# ---- 下载器进程表缓存：全程序只做这一份全量扫描，所有线程/请求共享 ----
# 之前每个调度线程每 5s 各自全量扫进程、首页每刷新再扫 6 次（Q8400 实测单次
# 扫描 ~120ms，后台与网页抢 CPU，首页响应被拖到 2.8s）。集中扫描后，新进程
# 起录/退出的感知最多延迟一个刷新周期（2s），调度循环 5s 一轮，语义不变。

PROC_CACHE = []                    # [(pid, cmdline, create_time, Process)] 在跑下载器快照
PROC_CACHE_TS = 0.0                # 最近一次扫描完成时刻（0=还没扫过第一轮）
proc_cache_lock = threading.Lock()


def proc_cache_loop():
    global PROC_CACHE, PROC_CACHE_TS
    name = os.path.basename(M3U8DL_EXE).lower()
    while not exit_flag:
        entries = []
        try:
            for p in psutil.process_iter(['pid', 'name', 'cmdline', 'create_time']):
                try:
                    if not p.info['name'] or p.info['name'].lower() != name:
                        continue
                    entries.append((p.info['pid'], ' '.join(p.info['cmdline'] or []),
                                    p.info['create_time'], psutil.Process(p.info['pid'])))
                except Exception:
                    continue
        except Exception:
            pass
        with proc_cache_lock:
            PROC_CACHE = entries
            PROC_CACHE_TS = time.time()
        sleep_intervals(PROC_CACHE_INTERVAL)


def find_m3u8dl_process(channel):
    """查该频道的下载器进程——读进程缓存（由 proc_cache_loop 周期刷新）。"""
    marker = f'fhws_{channel}_'
    with proc_cache_lock:
        snapshot = PROC_CACHE
    now = time.time()
    for pid, cmdline, create_time, proc in snapshot:
        if marker in cmdline:
            return proc, now - create_time
    return None, 0.0


def prog_path(p):
    """相对路径按程序所在目录解析成绝对路径（不依赖进程工作目录）"""
    if os.path.isabs(p):
        return p
    return os.path.join(startup_directory, p)


def kill_process(proc):
    try:
        if os.name == 'nt':
            os.system(f'taskkill /F /PID {proc.pid}')
        else:
            proc.kill()   # POSIX（Linux/容器）：直接 SIGKILL
    except Exception as e:
        print(f'杀进程失败: {e}', ymd())
    time.sleep(3.5)


def _kill_all_recorders():
    """按下载器 exe 名杀掉全部 N_m3u8DL-RE 录制进程（退出/重启时防孤儿）。

    只按进程名匹配：本程序（latetv.py / latetv.exe）与下载器不同名，不会误杀自己。
    不复用 kill_process（它每个进程睡 3.5s），退出场景要快。
    """
    import psutil
    target = os.path.basename(getattr(sys.modules[__name__], 'M3U8DL_EXE', 'N_m3u8DL-RE.exe')).lower()
    victims = []
    for p in psutil.process_iter(['name']):
        try:
            if p.info['name'] and p.info['name'].lower() == target:
                victims.append(p)
        except Exception:
            continue
    for p in victims:
        try:
            p.kill()
        except Exception:
            pass
    if victims:
        _, alive = psutil.wait_procs(victims, timeout=3)
        for p in alive:          # 3 秒还没死（罕见）再补刀
            try:
                p.terminate()
            except Exception:
                pass
    return len(victims)


def clear_stale_files(state):
    """清空 ramdisk 中转目录的全部残留文件。

    仅在下载器进程不在运行时调用（起录前/强杀后/程序启动），
    此时目录里的文件必然是死会话孤儿——不清理的话，残留分片会和
    新会话分片混进同一轮搬运候选，按 id 升序排序后小 id 残留先入库
    （此时 ids 为空，回绕检测无从比对），造成新旧纪元共存污染。
    """
    wdir = state.watch_dir()
    if not os.path.isdir(wdir):
        return
    for fname in os.listdir(wdir):
        try:
            os.remove(os.path.join(wdir, fname))
        except OSError:
            pass


def resolve_m3u8dl_path():
    """下载器实际路径：优先程序目录，找不到回退 PATH（Linux/容器装在 /usr/local/bin）。
    供起录参数使用；并发计数按进程名匹配，不依赖此路径。"""
    exe = M3U8DL_EXE
    if not os.path.isabs(exe):
        cand = prog_path(exe)
        if os.path.isfile(cand):
            return cand
        found = shutil.which(exe)
        if found:
            return found
    return exe


def build_record_command(state, best_stream, limit_sec):
    """构建起录参数列表（绝不走 shell：URL 带签名参数 &txSecret=..&txTime=.. 时，
    cmd 会把 & 当命令分隔符截断 URL，txTime 被当独立命令执行 → 403）"""
    hh = limit_sec // 3600
    mm = (limit_sec % 3600) // 60
    ss = limit_sec % 60
    limit_str = f'{hh:02d}:{mm:02d}:{ss:02d}'
    exe = resolve_m3u8dl_path()
    args = [exe]
    if M3U8DL_EXTRA_PARAM:
        args += shlex.split(M3U8DL_EXTRA_PARAM)
    args += ['--thread-count', str(state.thread_count),
             '--live-record-limit', limit_str,
             '--save-dir', SAVE_DIR,
             f'--tmp-dir={RAMDISK_ROOT}',
             '--save-name', f'fhws_{state.channel}_',
             best_stream]
    if state.task.get('Proxy'):
        args += ['--custom-proxy', state.task['Proxy']]
    return args


def probe_td_from_raw(state):
    """TARGETDURATION=-1 时实测源站片长：下载器解析源清单时把原始 m3u8 存为
    tmp 目录下 raw.m3u8，其中 #EXT-X-TARGETDURATION 就是源站声明的片长——
    一行正则即得，不解析 TS、不依赖 ffmpeg、连 JSON 都不用碰。
    取值向上取整（HLS 规范：TARGETDURATION ≥ 最大片长；声明不短于实际，
    播放器才不会提前请求下一片导致卡边）。成功后回写 tasks.json，配置不再是
    -1 → 探测天然只运行一次；探测期间 td() 退回 3 保证清单合法。"""
    if state.TARGETDURATION != -1:
        return
    raw_path = os.path.join(RAMDISK_ROOT, f'fhws_{state.channel}_', 'raw.m3u8')
    try:
        if not os.path.isfile(raw_path):
            return                          # 本轮还没写出（解析需 1~2s），下轮录制循环顺带再查
        with open(raw_path, encoding='utf-8-sig') as f:    # 文件带 BOM，必须 utf-8-sig
            m = re.search(r'#EXT-X-TARGETDURATION:\s*([\d.]+)', f.read())
        if not m:
            return
        td = max(1, math.ceil(float(m.group(1))))
    except Exception:
        return                              # 老版本下载器无 raw.m3u8 / 读取异常 → 保持 -1 下轮再试
    # 回写配置：点播与重启后依然有效（内存法在"重启后未开录就点播"时会拿到 -1 直接乱套）
    tasks = load_tasks()
    if state.name in tasks:
        tasks[state.name]['TARGETDURATION'] = td
        save_tasks(tasks)
    state.task['TARGETDURATION'] = td
    state.TARGETDURATION = td
    print(f'[实测] {state.name} ch{state.channel} 源站声明片长 {m.group(1)}s → '
          f'TARGETDURATION={td} 已回写 tasks.json（仅探测这一次）', ymd())


def _count_record_procs():
    """统计当前在跑的下载器进程数——直接读共享进程缓存，不再每次全量扫进程表。

    进程名单来自 proc_cache_loop 按 exe 名匹配（不按全路径：Windows 下映射盘/
    短路径形态导致路径比对恒偏少，进程名匹配天然免疫）。"""
    with proc_cache_lock:
        return len(PROC_CACHE)


def recorder_loop(state):
    if not state.task.get('enabled', True):
        print(f"[录制] {state.name} [ch{state.channel}] 已停用（enabled=false），不启动预录", ymd())
        return
    print(f"[录制] 启动 {state.name} [ch{state.channel}] 预录窗口:{state.recordWindows or '未配置(不录制)'}", ymd())
    while monitor_flags.get(state.name) and not exit_flag:
        try:
            # 僵尸防护：任务被删除/改名/改号/停用后，旧调度线程手里的 state 已过期，
            # 它做任何清理或起录都可能是帮倒忙（给已删频道起进程、杀别频道的新进程）。
            # 每轮先对一遍身份，不符就只睡觉；比对的几项正是编辑页能改的字段。
            try:
                _tn = load_tasks()
                _t = _tn.get(state.name)
                if _t is None or int(_t.get('channel', -1)) != state.channel \
                        or _t.get('url') != state.task.get('url') \
                        or not _t.get('enabled', True):
                    sleep_intervals(5)
                    continue
            except Exception:
                pass   # tasks 读取失败不阻断本轮，下轮再验
            in_win, remaining = window_state(state.windows)
            proc, elapsed = find_m3u8dl_process(state.channel)
            now = time.time()
            if state.TARGETDURATION == -1:
                probe_td_from_raw(state)    # -1 实测：raw.m3u8 写出即回写配置，探测只跑一次
            # 新窗口开始检测：首次起录加 0~30s 随机抖动错峰——整点多频道齐醒瞬时
            # 连发取流，易触发源站对同 IP 并发连接的限速（403 / 清单刷新超时）
            if in_win and not state.prev_in_win:
                state.start_after_ts = now + random.uniform(0, 30)
            state.prev_in_win = in_win
            if proc:
                if not state.proc_started:
                    state.proc_started = now - elapsed
                    state.proc_limit = 0  # 来源不明的进程，limit 未知
                if elapsed > QUICK_FAIL_SEC:
                    state.fail_count = 0   # 稳定运行过 = 上次起录成功，重置退避
                # 产出活性判活：新架构下搬运线程几秒内就搬走分片，中转目录在两次
                # 播放列表刷新(13~15s)之间是空的——"目录里没文件"≠"卡住"。
                # 用两个信号确认产出：① 搬运线看到/搬走任何文件（transfer_loop 维护
                # last_prod_ts）；② 下载器 CPU 时间增量（下载解复用写盘必然耗 CPU，
                # 挂死进程增量≈0）
                try:
                    cpu = sum(proc.cpu_times()[:2])
                except Exception:
                    cpu = None
                if cpu is not None and state.last_cpu_total is not None \
                        and cpu - state.last_cpu_total > 0.2:
                    state.last_prod_ts = now
                state.last_cpu_total = cpu
                last_dl = now - state.last_prod_ts
                # 卡住检测：运行一段时间后长时间无任何产出信号 → 杀掉，下一轮自动重启
                if elapsed > STUCK_KILL_MIN_ELAPSED and last_dl > STUCK_KILL_SEC:
                    print(f'[录制] {state.name} 疑似卡住（{last_dl:.0f}s 无新文件），强制重启', ymd())
                    kill_process(proc)
                    clear_stale_files(state)
                    state.proc_started = 0
                    state.proc_limit = 0
                elif not in_win:
                    # 窗口已结束仍存活：下载器常慢于实时，limit 到点后还要花时间
                    # 收尾"已解析待下载"的存量分片，收完自行退出——此时强杀只会
                    # 白砍掉排队中的数据。真卡死由上方产出活性检测兜底（无产出
                    # 即杀），这里只打一条节流日志，不干预进程。
                    if now - state.window_end_log_ts > 300:
                        print(f'[录制] {state.name} ch{state.channel} 窗口已结束，'
                              f'等待下载器收尾存量分片（收完自行退出，卡死由产出检测兜底）', ymd())
                        state.window_end_log_ts = now
            else:
                # 进程消失：补退出日志（此前完全静默，"死→补位"闭环不可见）。
                # 存活不足 QUICK_FAIL_SEC 的快速失败由下方退避日志负责，避免重复
                if state.proc_started and now - state.proc_started >= QUICK_FAIL_SEC:
                    print(f'[录制] {state.name} ch{state.channel} 录制进程退出'
                          f'（本次存活 {(now - state.proc_started) / 60:.1f} 分钟），槽位释放', ymd())
                state.proc_started = 0
                state.proc_limit = 0
                if in_win and remaining >= 30:
                    # 快速失败退避（先于取流：便宜，且源故障时省一次无谓网络请求）：
                    # 上次起录后不足 QUICK_FAIL_SEC 就死了 = 源站故障，
                    # 指数退避后再试，避免死源每 ~10s 无限重启刷进程
                    if state.last_launch_ts and now - state.last_launch_ts < QUICK_FAIL_SEC:
                        state.fail_count += 1
                        backoff = min(BACKOFF_BASE_SEC * (2 ** min(state.fail_count - 1, 5)),
                                      BACKOFF_MAX_SEC)
                        print(f'[录制] {state.name} ch{state.channel} 上次起录 '
                              f'{now - state.last_launch_ts:.0f}s 即退出（连续第 {state.fail_count} 次失败），'
                              f'退避 {backoff:.0f}s 后重试', ymd())
                        state.last_launch_ts = 0
                        sleep_intervals(backoff)
                        continue
                    # 起录抖动等待：只延迟新窗口的首次起录（补位时该时刻早已过期，不受影响）
                    if now < state.start_after_ts:
                        time.sleep(5.5)
                        continue
                    # 粗判（不持锁）：明显满槽直接让位，省一次取流网络请求；不作数，权威判定在锁内
                    running = _count_record_procs()
                    if running >= MAX_RECORD_PROCS:
                        if time.time() - state.last_slot_log > 120:
                            print(f'[录制] {state.name} ch{state.channel} 已有 {running}/{MAX_RECORD_PROCS} 个'
                                  f'录制进程在跑，本频道本轮让位（窗口剩 {remaining:.0f}s，到点未轮到即放弃）', ymd())
                            state.last_slot_log = time.time()
                    else:
                        # 窗口内、无进程 → 取流（锁外：网络请求秒级，不持锁等网络）
                        clear_stale_files(state)
                        best_stream = state.task['url']
                        try:
                            best_stream = get_best_stream_url(state.task['url'], state.task.get('Proxy') or None)
                        except Exception as e:
                            print(f'get_best_stream_url Error: {e}')
                        limit = int(remaining)
                        args = build_record_command(state, best_stream, limit)
                        # 锁内重数是唯一权威判定：起进程也在锁内，进程创建是同步的
                        # （CreateProcess 返回时已进系统进程表），后进锁的线程必然数到
                        # 先前已起的进程 → 同一时刻只有一个线程能"数槽+起进程"，超发不可能
                        with slot_lock:
                            in_slot = _count_record_procs()
                            if in_slot >= MAX_RECORD_PROCS:
                                if time.time() - state.last_slot_log > 120:
                                    print(f'[录制] {state.name} ch{state.channel} 已有 {in_slot}/{MAX_RECORD_PROCS} 个'
                                          f'录制进程在跑，本频道本轮让位（窗口剩 {remaining:.0f}s，到点未轮到即放弃）', ymd())
                                    state.last_slot_log = time.time()
                            else:
                                # limit = 窗口剩余时长，到点优雅自退
                                print(f'[录制] {state.name} ch{state.channel} 起录，窗口剩余 {remaining:.0f}s，'
                                      f'limit={limit}s，槽位 {in_slot + 1}/{MAX_RECORD_PROCS}', ymd())
                                print(' '.join(args))
                                # 参数列表直接 Popen（不走 shell）：URL 含 & ? 等特殊字符原样传给下载器。
                                # 录制进程降优先级：起录高峰不与桌面/网页服务抢 CPU 与磁盘 IO，
                                # 低配机（如 Q8400）多频道同时起录时整机不再卡死
                                _pop_kwargs = {}
                                if os.name == 'nt':
                                    _pop_kwargs['creationflags'] = subprocess.BELOW_NORMAL_PRIORITY_CLASS
                                _rec_proc = subprocess.Popen(args, cwd=startup_directory, **_pop_kwargs)
                                if os.name != 'nt':
                                    # POSIX 侧等价处理；preexec_fn 在多线程程序里不安全，
                                    # 改为进程起来后立刻用 psutil 调 nice（失败无害，进程可能已退出）
                                    try:
                                        psutil.Process(_rec_proc.pid).nice(10)
                                    except Exception:
                                        pass
                                state.proc_started = time.time()
                                state.proc_limit = limit
                                state.last_launch_ts = time.time()
                                state.last_prod_ts = time.time()   # 起录即视为产出起点
                                state.last_cpu_total = None
                        time.sleep(5.5)
        except Exception as e:
            print(f'[录制] {state.name} 发生错误: {e}', ymd())
            traceback.print_exc()
        sleep_intervals(5)
    print(f'{state.name} [ch{state.channel}] 录制线程结束', ymd())


# ================= 线程启停 =================

def stop_monitoring(task_name):
    if task_name in monitor_flags:
        monitor_flags[task_name] = False
        thread = monitor_threads.get(task_name)
        if thread:
            thread.join(timeout=10)
        monitor_threads.pop(task_name, None)
        monitor_flags.pop(task_name, None)


def start_global_threads():
    global global_threads_started
    if global_threads_started:
        return
    global_threads_started = True
    threading.Thread(target=proc_cache_loop, daemon=True).start()
    threading.Thread(target=transfer_loop, daemon=True).start()
    threading.Thread(target=cleanup_loop, daemon=True).start()
    threading.Thread(target=reconcile_loop, daemon=True).start()


DEAD_CHANNEL_AGE_SEC = 48 * 3600   # 死频道残留判定：task 已不存在且目录内最新文件超过该时长未更新


def _newest_mtime(path):
    """目录树内最新文件的 mtime；空目录返回 0"""
    newest = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                newest = max(newest, os.path.getmtime(os.path.join(root, f)))
            except OSError:
                pass
    return newest


def cleanup_dead_channels():
    """启动清理死频道残留：ch{N}/quarantine_ch{N}/fhws_{N}_ 的 N 不在 tasks 里、
    且最新内容超过 48 小时无更新 → 整目录删除并同步清索引。
    防反复增删频道后磁盘被无名数据填满，也防旧号被新频道复用时吃到陈年分片"""
    try:
        live = {int(t['channel']) for t in load_tasks().values()}
    except Exception as e:
        print(f'[清理] 死频道检测跳过（tasks 读取失败: {e}）', ymd())
        return
    now = time.time()
    dead = []   # (频道号, 描述)
    # HDD 缓存 + 回绕隔离区（ch{N} / quarantine_ch{N}）
    if os.path.isdir(HDD_ROOT):
        for entry in os.listdir(HDD_ROOT):
            m = re.fullmatch(r'(?:quarantine_)?ch(\d+)', entry)
            if not m or int(m.group(1)) in live:
                continue
            path = os.path.join(HDD_ROOT, entry)
            newest = _newest_mtime(path)
            if newest and now - newest < DEAD_CHANNEL_AGE_SEC:
                continue          # 48h 内还有动静：可能是刚删的任务，给用户留后悔期
            shutil.rmtree(path, ignore_errors=True)
            dead.append((int(m.group(1)),
                         f'{entry}({(now - newest) / 3600:.0f}h 前最后更新)' if newest else f'{entry}(空)'))
    # ramdisk 中转（fhws_{N}_ 前缀，暂存性质，同样 48h 规则）
    if os.path.isdir(RAMDISK_ROOT):
        for entry in os.listdir(RAMDISK_ROOT):
            m = re.match(r'^fhws_(\d+)_', entry)
            if not m or int(m.group(1)) in live:
                continue
            path = os.path.join(RAMDISK_ROOT, entry)
            newest = _newest_mtime(path)
            if newest and now - newest < DEAD_CHANNEL_AGE_SEC:
                continue
            shutil.rmtree(path, ignore_errors=True)
            dead.append((int(m.group(1)), entry))
    if not dead:
        return
    # 索引同步：目录删了，DB 行与 epoch 元数据一并清（防同号新频道撞悬空索引）
    for ch in {c for c, _ in dead}:
        db_delete_channel(ch)
        db_meta_del(f'epoch_cap:{ch}')
    print(f'[清理] 死频道残留（task 不存在且超 48h）：{", ".join(d for _, d in dead)}', ymd())


def start_all_monitoring__():
    global states, ts_task
    dict_task = load_tasks()
    for name in list(monitor_flags):
        stop_monitoring(name)
    states = {}
    ts_task = {}
    db_init()
    cleanup_dead_channels()   # 启动即扫一遍死频道残留（task 不存在且超 48h）
    for name, task_info in dict_task.items():
        state = ChannelState(name, task_info)
        pairs, healed = state.scan_disk()          # 启动扫盘（无并发，文件系统=事实来源）
        state.apply_disk_pairs(pairs, healed)
        # 清残留前先看下载器是否在跑：程序启动时目录里全是死会话孤儿，必清；
        # 运行期被保存/删除/清缓存触发重建时，别的频道可能正在录制——不清，删了在写分片
        _live_proc, _ = find_m3u8dl_process(state.channel)
        if not _live_proc:
            clear_stale_files(state)
        states[name] = state
        ts_task[name] = {**task_info, 'env': state}
        print(f'[初始化] {name} ch{state.channel} 磁盘分片 {len(state.ids)} 个，'
              f'窗口:{state.recordWindows or "(未配置)"}', ymd())
    for name, st in states.items():
        if not st.task.get('enabled', True):
            print(f'[初始化] {name} ch{st.channel} 已停用（存量缓存仍可点播）', ymd())
            continue
        monitor_flags[name] = True
        t = threading.Thread(target=recorder_loop, args=(states[name],), daemon=True)
        t.start()
        monitor_threads[name] = t
    start_global_threads()


start_mutex = threading.Lock()   # 重建互斥：网页并发请求（双击保存/边保存边清缓存）会同时触发
                                 # start_all_monitoring，无锁则两套重建交错，每频道跑出两个调度线程

def start_all_monitoring():
    if not start_mutex.acquire(blocking=False):
        print('[初始化] 已有一次重建在进行，本次触发忽略', ymd())
        return
    def _run():
        try:
            start_all_monitoring__()
        finally:
            start_mutex.release()
    threading.Thread(target=_run).start()


# ================= 页面与管理接口 =================

def db_channel_stats(channel):
    """分片数/总字节/最新分片时间（sqlite 账本，一条查询）"""
    try:
        with db_lock:
            row = db_conn.execute(
                'SELECT COUNT(*), COALESCE(SUM(size),0), COALESCE(MAX(mtime),0) '
                'FROM segments WHERE channel=?', (channel,)).fetchone()
        return int(row[0]), int(row[1]), float(row[2])
    except Exception:
        return 0, 0, 0.0


def fmt_hms(sec):
    sec = int(sec)
    h, m = sec // 3600, (sec % 3600) // 60
    if h >= 24:
        return f'{h // 24}d{h % 24}h{m:02d}m'
    return f'{h}h{m:02d}m'


def fmt_size(n):
    if n >= 1024 ** 3:
        return f'{n / 1024 ** 3:.1f} GB'
    if n >= 1024 ** 2:
        return f'{n / 1024 ** 2:.1f} MB'
    return f'{n / 1024:.0f} KB'


def next_window_text(windows):
    """下一个窗口的开始时刻文本（当前已在窗口内则返回''）"""
    now = datetime.now()
    cur = now.hour * 60 + now.minute
    best = None
    for s, e in windows:
        start_s = s if s > cur else s + 1440   # 明天
        if best is None or start_s < best:
            best = start_s
    if best is None:
        return ''
    d = now + timedelta(minutes=best - cur)
    return d.strftime('%H:%M')


def window_end_text(windows):
    """当前所在窗口的结束时刻文本"""
    now = datetime.now()
    cur = now.hour * 60 + now.minute
    for s, e in windows:
        if s <= e and s <= cur < e:
            return (now + timedelta(minutes=e - cur)).strftime('%H:%M')
        if s > e and (cur >= s or cur < e):  # 跨零点
            adv = (e + 1440 - cur) if cur >= s else (e - cur)
            return (now + timedelta(minutes=adv)).strftime('%H:%M')
    return ''


def channel_runtime_stats(task, state):
    """单频道运行态：状态徽章文本/样式 + 窗口信息 + 分片统计（供 index.html）"""
    st = {
        'badge': '待命', 'badge_cls': 'secondary',
        'detail': '', 'win': task.get('recordWindows', ''),
        'seg': 0, 'cap': 0, 'size': '0 KB', 'latest': '-',
        'req': '无', 'watching': False,     # 最后点播时间（reqStamp 内存态，重启清零）
    }
    if not state:
        st['badge'] = '未初始化'
        return st
    seg, size, latest = db_channel_stats(state.channel)
    with state.lock:
        seg = len(state.ids)
    st['seg'] = seg
    st['cap'] = state.max_segments()
    st['size'] = fmt_size(size)
    st['latest'] = datetime.fromtimestamp(latest).strftime('%m-%d %H:%M:%S') if latest > 0 else '-'   # 带月日：最新片可能是昨天的
    if state.reqStamp > 0:
        # 带月日：跨天录制时"最后点播"可能是昨天，只给时分会有歧义
        st['req'] = datetime.fromtimestamp(state.reqStamp).strftime('%m-%d %H:%M:%S')
        st['watching'] = state.watched()

    in_win, remaining = window_state(state.windows)
    proc, elapsed = find_m3u8dl_process(state.channel)
    if proc:
        st['badge'], st['badge_cls'] = '录制中', 'success'
        if state.proc_limit > 0 and state.proc_started > 0:
            end_ts = state.proc_started + state.proc_limit
            st['detail'] = f'{datetime.fromtimestamp(end_ts).strftime("%H:%M")} 优雅退出'
        elif state.windows:
            st['detail'] = f'{window_end_text(state.windows) or "?"} 窗口结束'
    elif in_win:
        if state.fail_count > 0:
            st['badge'] = f'退避重试×{state.fail_count}'
            st['badge_cls'] = 'warning'
            st['detail'] = f'源故障，最多等 {BACKOFF_MAX_SEC}s 后重试'
        else:
            running = _count_record_procs()
            if running >= MAX_RECORD_PROCS:
                st['badge'], st['badge_cls'] = '等待槽位', 'info'
                st['detail'] = f'并发已满（{running}/{MAX_RECORD_PROCS}），有进程退出即补位'
            else:
                st['badge'], st['badge_cls'] = '起录中', 'warning'
    else:
        st['badge'], st['badge_cls'] = '窗口外', 'secondary'
        nxt = next_window_text(state.windows)
        if nxt:
            st['detail'] = f'下次窗口 {nxt}'
    return st


def drive_free_info(path):
    """盘符 + 剩余百分比 + 真实剩余空间（缓存可能在 Z 盘 ramdisk、HDD 在 I 盘，需分盘显示）"""
    try:
        du = shutil.disk_usage(path)
        drive = os.path.splitdrive(os.path.abspath(path))[0] or '?'
        return {'drive': drive, 'pct': f'{100.0 * du.free / du.total:.1f}%', 'free': fmt_size(du.free)}
    except Exception:
        return None


def global_runtime_stats():
    """全局状态条：运行时长 / HDD 占用 / ramdisk 占用 / 分盘剩余空间"""
    total_size, total_cnt = 0, 0
    try:
        with db_lock:
            row = db_conn.execute('SELECT COUNT(*), COALESCE(SUM(size),0) FROM segments').fetchone()
        total_cnt, total_size = int(row[0]), int(row[1])
    except Exception:
        pass
    rd_size = 0
    for root, _, files in os.walk(RAMDISK_ROOT):
        for f in files:
            try:
                rd_size += os.path.getsize(os.path.join(root, f))
            except Exception:
                pass
    # 分盘显示：HDD 盘必显；ramdisk 在另一块盘则加显一张卡
    disks = []
    hdd_info = drive_free_info(HDD_ROOT)
    if hdd_info:
        disks.append({'label': f'HDD 盘 {hdd_info["drive"]}', 'text': f'{hdd_info["pct"]} · 剩 {hdd_info["free"]}'})
    rd_drive = os.path.splitdrive(os.path.abspath(RAMDISK_ROOT))[0]
    hdd_drive = os.path.splitdrive(os.path.abspath(HDD_ROOT))[0]
    if rd_drive != hdd_drive:
        rd_info = drive_free_info(RAMDISK_ROOT)
        if rd_info:
            disks.append({'label': f'ramdisk 盘 {rd_info["drive"]}', 'text': f'{rd_info["pct"]} · 剩 {rd_info["free"]}'})
    # 磁盘紧张警示：HDD 空闲绝对 GB 低于触发线时界面红字提示
    shrink_warn = ''
    try:
        if hdd_info:
            usage = shutil.disk_usage(HDD_ROOT)
            gb_val = usage.free / (1024 ** 3)
            if gb_val < FREE_MIN_GB:
                shrink_warn = (f'磁盘空间不足（空闲 {gb_val:.0f}GB < 保命线 {FREE_MIN_GB:.0f}GB），'
                               f'兜底收缩会持续压缩缓存——4 小时保底让位于磁盘保命。')
    except Exception:
        pass
    return {
        'uptime': fmt_hms(time.time() - PROGRAM_START_TS),
        'hdd': f'{fmt_size(total_size)} · {total_cnt} 片',
        'ramdisk': fmt_size(rd_size),
        'disks': disks,
        'shrink_warn': shrink_warn,
    }


@app.route('/')
def index():
    url_port = request.host.split(':')[1] if ':' in request.host else '80'
    tasks = load_tasks()
    stats = {name: channel_runtime_stats(task, ts_task.get(name, {}).get('env'))
             for name, task in tasks.items()}
    glob = global_runtime_stats()
    cfg = load_config(CONFIG_FILE)
    return render_template('index.html', tasks=tasks, stats=stats, glob=glob,
                           cfg=cfg, url_port=url_port)


@app.route('/log')
def log_page():
    return render_template('log.html')


@app.route('/log/data')
def log_data():
    with hls_log_lock:
        lines = list(HLS_LOG)
    return {'lines': list(reversed(lines))}  # 最新在上


@app.route('/save_config', methods=['POST'])
def save_config():
    """界面写 latetv.json；运行中的程序仍用旧值，需手动重启生效"""
    path = CONFIG_FILE
    editable = {
        'PROXY_PORT': int, 'M3U8DL_EXE': str, 'M3U8DL_EXTRA_PARAM': str,
        'RAMDISK_ROOT': str, 'HDD_DIR': str, 'SAVE_DIR': str,
        'TRANSFER_INTERVAL': float, 'WATCH_INTERVAL': int, 'PLAY_BUFF_KEEP': int,
        'THREAD_COUNT_DEFAULT': int, 'KEEP_HOURS_DEFAULT': float,
        'FREE_MIN_GB': float,
        'SHRINK_RESERVE': int,
        'MAX_RECORD_PROCS': int,
        'TRANSFER_BATCH_HDD_MIN': int, 'TRANSFER_BATCH_AGE_SEC': int,
        'STUCK_KILL_SEC': int, 'STUCK_KILL_MIN_ELAPSED': int,
        'QUICK_FAIL_SEC': int, 'BACKOFF_BASE_SEC': int, 'BACKOFF_MAX_SEC': int,
        'WRAP_CONFIRM_COUNT': int,
    }
    try:
        cfg = load_config(path)
    except Exception:
        cfg = {}
    changed = 0
    for key, cast in editable.items():
        v = request.form.get(key)
        if v is None:
            continue
        v = v.strip()
        if v == '':
            continue
        try:
            cfg[key] = cast(v)
            changed += 1
        except (ValueError, TypeError):
            return f'{key} 的值无效: {v}', 400
    atomic_write_json(path, cfg)
    flash(f'系统配置已保存（{changed} 项）。运行中的程序仍用旧值，需手动重启后生效。', 'success')
    return redirect(url_for('index'))


@app.route('/save_task', methods=['POST'])
def save_task():
    tasks = load_tasks()
    name = request.form['name']
    comment = request.form.get('comment', '')
    url = request.form['url']
    original_name = request.form.get('original_name')
    editing = bool(original_name and original_name in tasks)
    old_channel = tasks[original_name]['channel'] if editing else None   # 改号迁移用（改号判定在下方）
    # 频道号留空：编辑时沿用原号；新建时从 100 起自动分配（跳过已占号与 hdd_cache 里已存在的历史目录）
    channel_raw = request.form.get('channel', '').strip()
    if channel_raw == '':
        if editing:
            channel = tasks[original_name]['channel']
        else:
            used = {t['channel'] for t in tasks.values()}
            hdd_root = HDD_ROOT
            channel = 100
            while channel in used or os.path.isdir(os.path.join(hdd_root, f'ch{channel}')):
                channel += 1
    else:
        channel = int(channel_raw)
    Proxy = request.form.get('Proxy', '')
    TARGETDURATION = request.form.get('TARGETDURATION', 3)
    if TARGETDURATION in (None, ''):
        TARGETDURATION = 3
    else:
        TARGETDURATION = int(TARGETDURATION)

    # 编辑时按原键排除自己（改名/改号都不误判）；新增时谁都不排除，重号照拦
    if not is_channel_unique(tasks, channel, original_name if editing else None):
        return "频道必须唯一。", 400

    # ---- 改号迁移：缓存/索引跟着新频道号走（只改名不动号则完全不受影响）----
    if editing and old_channel != channel:
        proc, _ = find_m3u8dl_process(old_channel)
        if proc:
            return "该频道正在录制，不能改号（等窗口结束或先停用该频道；改其他字段不受限）。", 400
        # 闸门二：新号已有数据 → 拒绝，防止旧数据被覆盖或混入
        clash = []
        with db_lock:
            if db_conn.execute('SELECT 1 FROM segments WHERE channel=? LIMIT 1', (channel,)).fetchone():
                clash.append('分片索引')
        for p, label in ((os.path.join(HDD_ROOT, f'ch{channel}'), 'HDD 缓存'),
                         (os.path.join(HDD_ROOT, f'quarantine_ch{channel}'), '回绕隔离区')):
            if os.path.isdir(p) and os.listdir(p):
                clash.append(label)
        if clash:
            return f"频道号 {channel} 已有历史数据（{'、'.join(clash)}），换个号或先清理。", 400
        # 新号目录存在但为空 → 腾位（os.rename 不允许落到已存在的路径上）
        for p in (os.path.join(HDD_ROOT, f'ch{channel}'),
                  os.path.join(HDD_ROOT, f'quarantine_ch{channel}')):
            try:
                os.rmdir(p)
            except OSError:
                pass
        # 执行迁移：目录 rename（同盘瞬时，几 GB 也是秒级）→ 索引过户 → ramdisk 死会话清掉
        try:
            old_hdd = os.path.join(HDD_ROOT, f'ch{old_channel}')
            if os.path.isdir(old_hdd):
                os.rename(old_hdd, os.path.join(HDD_ROOT, f'ch{channel}'))
                print(f'[迁移] {original_name} ch{old_channel} → ch{channel}：HDD 缓存/索引已过户', ymd())
            old_q = os.path.join(HDD_ROOT, f'quarantine_ch{old_channel}')
            if os.path.isdir(old_q):
                os.rename(old_q, os.path.join(HDD_ROOT, f'quarantine_ch{channel}'))
        except OSError as e:
            return f"缓存目录迁移失败: {e}", 500
        db_rename_channel(old_channel, channel)
        # ramdisk 中转残留：此时无录制进程，里面只有已转移/死会话文件，新号也用不到旧目录
        try:
            if os.path.isdir(RAMDISK_ROOT):
                for entry in os.listdir(RAMDISK_ROOT):
                    if entry.startswith(f'fhws_{old_channel}_'):
                        shutil.rmtree(os.path.join(RAMDISK_ROOT, entry), ignore_errors=True)
        except Exception as e:
            print(f'[迁移] ramdisk 残留清理失败（不影响数据）: {e}', ymd())

    if original_name is None and name in tasks:
        return f"{name} {tasks[name]['channel']} 已经存在。", 400
    if original_name and original_name != name:
        if original_name in tasks:
            del tasks[original_name]

    existing = tasks.get(original_name if original_name in tasks else name, {})
    # v4 遗留死字段（tscount/interval/filterHours）在保存时顺带清除
    # 注意：idLianxu 不是死字段——控制下发 m3u8 是否在断档处打 DISCONTINUITY
    for k in ('tscount', 'interval', 'filterHours'):
        existing.pop(k, None)
    tasks[name] = {
        **existing,
        'name': name,
        'comment': comment,
        'url': url,
        'channel': channel,
        'Proxy': Proxy,
        'TARGETDURATION': TARGETDURATION,
        'idLianxu': request.form.get('idLianxu', 'yes'),
        'enabled': request.form.get('enabled') == 'on',   # 启用开关：停用=不预录、存量仍可点播
    }
    # 表单里带了新字段则更新（recordWindows 为空时不覆盖，避免误清空）
    for key, cast in (('recordWindows', str), ('keepHours', float), ('threadCount', int)):
        v = request.form.get(key)
        if v not in (None, ''):
            tasks[name][key] = cast(v)

    save_tasks(tasks)
    start_all_monitoring()
    return redirect(url_for('index'))


@app.route('/delete_task/<path:name>')
def delete_task(name):
    tasks = load_tasks()
    if name in tasks:
        stop_monitoring(name)
        del tasks[name]
        save_tasks(tasks)
    start_all_monitoring()
    return redirect(url_for('index'))


@app.route('/delete_task_ts_files/<path:name>')
def delete_task_ts_files(name):
    tasks = load_tasks()
    if name in tasks:
        channel = tasks[name]['channel']
        state = get_channel_state(channel)
        if state:
            with state.lock:
                state.ids = []
                state.fn = {}
                state.epoch_cap = 0
                db_meta_del(f'epoch_cap:{channel}')
                state.reset_playback()
        db_delete_channel(channel)
        for d in (os.path.join(HDD_ROOT, f'ch{channel}'),
                  getattr(state, 'wrap_quarantine_dir', None) or os.path.join(HDD_ROOT, f'quarantine_ch{channel}'),
                  state.ramdisk_base if state else os.path.join(RAMDISK_ROOT, f'fhws_{channel}_')):
            try:
                shutil.rmtree(d)
            except Exception as e:
                print(f'shutil.rmtree Error: {e}')


    start_all_monitoring()
    return redirect(url_for('index'))


@app.route('/restart')
def restart():
    _kill_all_recorders()   # 先结束录制进程，避免 taskkill 自己后留下孤儿下载器继续录
    if os.name != 'nt':
        # Linux/容器：直接退出，交给 Docker restart 策略（unless-stopped）拉起新进程
        print('[重启] POSIX/容器环境：进程即将退出，由 Docker restart 策略拉起', ymd())
        threading.Timer(1.0, os._exit, args=(3,)).start()
        return "重启中...（容器将由 restart 策略自动拉起）"
    pid = os.getpid()
    exe_name = os.path.basename(sys.argv[0])
    exe_path = os.path.join(startup_directory, exe_name)
    bat_content = f"""
cd /d "%~dp0"
taskkill /F /PID {pid}
timeout /t 8
cd "{startup_directory}"
start /B "" "{exe_path}"
 del "%~f0"
"""
    print('startup_directory', startup_directory)
    print("sys.argv[0]", sys.argv[0])
    with open('restart_flask.bat', 'w') as bat_file:
        bat_file.write(bat_content)
    subprocess.Popen(['restart_flask.bat'], shell=True)
    return "重启中..."


# ================= 播放服务 =================

class RegexConverter(BaseConverter):
    def __init__(self, url_map, *items):
        super(RegexConverter, self).__init__(url_map)
        self.regex = items[0]


app.url_map.converters['regex'] = RegexConverter


def m3u8_response(content):
    return Response(content, content_type='application/vnd.apple.mpegurl',
                    headers={'Access-Control-Allow-Origin': '*'})


# ================= 独立回看页（VOD 全片拖动 + 分片级掐头掐尾）=================

@app.route('/review/<int:channel>')
def review_page(channel):
    state = get_channel_state(channel)
    if not state:
        return f"频道 {channel} 未找到。", 404
    return render_template('review.html', task=state, url_port=(
        request.host.split(':')[1] if ':' in request.host else '80'))


@app.route('/<int:channel>/vod.m3u8')
@timing_decorator('')
def generate_vod_m3u8(channel):
    """VOD/EVENT 型全量清单：?from=起始分片id，从该片开始一直播到缓存末尾。
    录制窗口内用 EVENT 型（hls.js 持续轮询、可任意拖动）；窗口外补 ENDLIST 封闭清单。"""
    state = get_channel_state(channel)
    if not state:
        return f"频道 {channel} 未找到。", 404
    state.reqStamp = time.time()
    from_seq = request.args.get('from', type=int) or 0
    TD = state.td()
    with state.lock:
        body = []
        first_id = 0
        prev = None
        disc_n = 0
        seg_n = 0
        for fid in state.ids:
            if from_seq and fid < from_seq:
                continue
            fname = state.fn.get(fid)
            if not fname:
                continue
            if not body:
                first_id = fid
            elif state.id_lianxu and fid != prev + 1:
                body.append('#EXT-X-DISCONTINUITY')
                disc_n += 1
            # EXTINF 写满声明片长：TD 已向上取整（≥ 最大真实片长），EXTINF=TD 满足
            # HLS 规范（EXTINF ≤ TARGETDURATION），每片时长不少算，进度条/拖轴更准
            body.append(f'#EXTINF:{TD:.6f},')
            body.append(fname)
            seg_n += 1
            prev = fid
        if not body:
            return m3u8_response(
                f'#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:{TD}\n#EXT-X-ENDLIST\n')
        head = ['#EXTM3U', '#EXT-X-VERSION:3', f'#EXT-X-TARGETDURATION:{TD}',
                '#EXT-X-PLAYLIST-TYPE:EVENT', f'#EXT-X-MEDIA-SEQUENCE:{first_id}']
        in_win, _ = window_state(state.windows)
        if not in_win:
            body.append('#EXT-X-ENDLIST')
        content = '\n'.join(head + body)
        hls_log_write(f'ch{channel} VOD 清单下发 from={from_seq} 片数={seg_n} '
                      f'断档={disc_n} 窗口内={in_win}')
    return m3u8_response(content)


@app.route('/<int:channel>/segments')
def channel_segments(channel):
    """回看页分片列表：id 升序 + 落盘时刻（账本 mtime）+ 大小。"""
    state = get_channel_state(channel)
    if not state:
        return {'error': f'频道 {channel} 未找到'}, 404
    with db_lock:
        rows = db_conn.execute('SELECT fname, mtime, size FROM segments WHERE channel=?',
                               (channel,)).fetchall()
    meta = {r[0]: (r[1], r[2]) for r in rows}
    segs = []
    with state.lock:
        for fid in state.ids:
            fname = state.fn.get(fid)
            if not fname:
                continue
            mt, sz = meta.get(fname, (0, 0))
            segs.append({'id': fid, 't': int(mt), 's': sz})
    return {'name': state.name, 'td': state.td(),
            'count': len(segs), 'segments': segs}


def _purge_segments(state, doomed):
    """删除指定分片：内存 ids/fn + 账本 + 磁盘文件三同步。
    播放锚点若被删则重置（下次拉清单从最旧分片开播）。返回 (deleted_fnames, freed_bytes)。"""
    deleted = []
    with state.lock:
        doomed_set = set(doomed)
        state.ids = [i for i in state.ids if i not in doomed_set]
        for fid in doomed:
            fname = state.fn.pop(fid, None)
            if fname:
                deleted.append(fname)
        if state.anchor_seq and state.anchor_seq not in state.fn:
            state.anchor_seq = 0
            state.anchor_stamp = 0.0
            state.playhead_seq = 0
            state.m3u8_content = ''
    freed = 0
    for fname in deleted:
        try:
            p = os.path.join(state.hdd_dir, fname)
            freed += os.path.getsize(p)
            os.remove(p)
        except OSError:
            pass
    db_delete(state.channel, deleted)
    return deleted, freed


def _purge_and_reply(state, doomed, log_tag):
    deleted, freed = _purge_segments(state, doomed)
    freed_mb = round(freed / 1048576, 1)
    print(f'[回看] {state.name} ch{state.channel} {log_tag}：删除 {len(deleted)} 片，'
          f'释放 {freed_mb}MB', ymd())
    return {'ok': True, 'deleted': len(deleted), 'freed_mb': freed_mb}


@app.route('/api/preview_command', methods=['POST'])
def api_preview_command():
    """编辑页「试录命令」：按表单当前值（未保存也生效）拼一条限录 10 分钟的
    N_m3u8DL-RE 命令。复用 build_record_command，保证测试命令与真实起录完全
    同构；输出目录就是真实缓存目录——手动试录的分片会被搬运线正常收编入库，
    等同一次按需录制，无需预约窗口。"""
    data = request.get_json(force=True)
    try:
        channel = int(data['channel'])
        url = (data.get('url') or '').strip()
        threads = max(1, min(16, int(data.get('threadCount') or 4)))
    except Exception:
        return {'ok': False, 'msg': '参数错误（频道号/线程数）'}, 400
    if not url:
        return {'ok': False, 'msg': 'URL 为空'}, 400

    class _Stub:                       # build_record_command 只用这三个字段
        pass
    st = _Stub()
    st.channel = channel
    st.thread_count = threads
    st.task = {'Proxy': (data.get('Proxy') or '').strip()}
    args = build_record_command(st, url, 600)      # 试录固定 10 分钟
    cmd = subprocess.list2cmdline(args)
    # 同频道已有下载器在跑时提醒：两个进程写同一频道会互相干扰
    proc, _ = find_m3u8dl_process(channel)
    return {'ok': True, 'cmd': cmd,
            'warn': '注意：该频道当前已有下载器在运行（录制窗口中或上次试录未结束），先停掉再试' if proc else ''}


@app.route('/api/trim', methods=['POST'])
def api_trim():
    """掐头：删除基准分片之前的全部分片（保留从基准片开始）。
    正在录制不受影响（新分片 id 更大，照常入库）。"""
    data = request.get_json(force=True)
    try:
        channel = int(data['channel'])
        seq = int(data['seq'])
    except Exception:
        return {'ok': False, 'msg': '参数错误'}, 400
    state = get_channel_state(channel)
    if not state:
        return {'ok': False, 'msg': '频道不存在'}, 404
    with state.lock:
        hi = bisect.bisect_left(state.ids, seq)   # ids[:hi] 全部 < seq
        doomed = state.ids[:hi]
    return _purge_and_reply(state, doomed, f'掐头（保留自 id={seq}）')


@app.route('/api/trim_range', methods=['POST'])
def api_trim_range():
    """区间删除：删除 [start, end] 闭区间内的全部分片（含端点）。"""
    data = request.get_json(force=True)
    try:
        channel = int(data['channel'])
        start = int(data['start'])
        end = int(data['end'])
    except Exception:
        return {'ok': False, 'msg': '参数错误'}, 400
    if start > end:
        return {'ok': False, 'msg': '起始片不能大于结束片'}, 400
    state = get_channel_state(channel)
    if not state:
        return {'ok': False, 'msg': '频道不存在'}, 404
    with state.lock:
        lo = bisect.bisect_left(state.ids, start)
        hi = bisect.bisect_right(state.ids, end)
        doomed = state.ids[lo:hi]
    return _purge_and_reply(state, doomed, f'区间删除 {start}-{end}')


# ---- 区间合成 MP4（concat 无损拷流）----
EXPORT_JOBS = {}
export_jobs_lock = threading.Lock()


def _find_ffmpeg():
    """优先 exe 同目录（与 N_m3u8DL-RE 共用），其次 PATH。"""
    cand = prog_path('ffmpeg.exe')
    if os.path.isfile(cand):
        return cand
    return shutil.which('ffmpeg')


def _safe_fname(s):
    return re.sub(r'[\\/:*?"<>|]', '_', str(s)).strip() or 'export'


@app.route('/api/export', methods=['POST'])
def api_export():
    """区间合成 MP4：按账本顺序 concat 拷流（无损），空间不足直接拒绝并说明需要多少。"""
    data = request.get_json(force=True)
    try:
        channel = int(data['channel'])
        start = int(data['start'])
        end = int(data['end'])
    except Exception:
        return {'ok': False, 'msg': '参数错误'}, 400
    if start > end:
        return {'ok': False, 'msg': '起始片不能大于结束片'}, 400
    state = get_channel_state(channel)
    if not state:
        return {'ok': False, 'msg': '频道不存在'}, 404
    ffmpeg = _find_ffmpeg()
    if not ffmpeg:
        return {'ok': False, 'msg': '未找到 ffmpeg：请与 latetv.exe 同目录放置，或加入 PATH 环境变量'}, 400
    with state.lock:
        lo = bisect.bisect_left(state.ids, start)
        hi = bisect.bisect_right(state.ids, end)
        segs = [(fid, state.fn[fid]) for fid in state.ids[lo:hi] if fid in state.fn]
    if not segs:
        return {'ok': False, 'msg': '区间内没有可用的分片'}, 400
    total = 0
    for _, fname in segs:
        try:
            total += os.path.getsize(os.path.join(state.hdd_dir, fname))
        except OSError:
            pass
    # 空间预估：mp4 与 ts 总量相当，留 10% 容器余量 + 50MB 缓冲
    need = total * 1.1 + 50 * 1048576
    out_dir = data_path('exports')
    try:
        free = shutil.disk_usage(out_dir if os.path.isdir(out_dir) else DATA_DIR).free
    except Exception:
        free = None
    if free is not None and free < need:
        return {'ok': False, 'msg': f'磁盘剩余 {free / 1073741824:.1f} GB，不够完成本次合成：'
                                    f'区间 {len(segs)} 片共 {total / 1073741824:.2f} GB，'
                                    f'需要约 {need / 1073741824:.1f} GB，请先清理空间再试'}
    job = f'ch{channel}_{start}_{end}'
    with export_jobs_lock:
        old = EXPORT_JOBS.get(job)
        if old and old['state'] == 'running':
            return {'ok': False, 'msg': '该区间的合成已在进行中，请稍候'}, 400
        EXPORT_JOBS[job] = {'state': 'running', 'msg': '', 'path': '', 'size': 0,
                            't0': time.time(), 'elapsed': 0, 'count': len(segs)}
    os.makedirs(out_dir, exist_ok=True)
    # 文件名用区间两端的实际落盘时刻（账本 mtime），跨天时结束端带日期；拿不到时刻回退 id
    try:
        t_first = os.path.getmtime(os.path.join(state.hdd_dir, segs[0][1]))
        t_last = os.path.getmtime(os.path.join(state.hdd_dir, segs[-1][1]))
        d_first, d_last = datetime.fromtimestamp(t_first), datetime.fromtimestamp(t_last)
        span = (f"{d_first.strftime('%Y%m%d_%H%M%S')}-"
                + (d_last.strftime('%H%M%S') if d_first.date() == d_last.date()
                   else d_last.strftime('%Y%m%d_%H%M%S')))
    except Exception:
        span = f'{start}-{end}'
    out_path = os.path.join(out_dir, f'{_safe_fname(state.name)}_{span}.mp4')

    def _run():
        list_path = os.path.join(out_dir, f'{job}.txt')
        try:
            lines = []
            for _, fname in segs:
                p = os.path.join(state.hdd_dir, fname)
                if not os.path.isfile(p):
                    continue   # 合成期间被 keepHours 清理掉的边缘分片，跳过
                q = p.replace('\\', '/').replace("'", "'\\''")
                lines.append(f"file '{q}'")
            if not lines:
                raise RuntimeError('区间分片已全部被清理，无法合成')
            with open(list_path, 'w', encoding='utf-8') as f:
                f.write('\n'.join(lines))
            cmd = [ffmpeg, '-y', '-hide_banner', '-loglevel', 'error',
                   '-f', 'concat', '-safe', '0', '-i', list_path,
                   '-c', 'copy', '-movflags', '+faststart', out_path]
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=7200)
            if proc.returncode != 0:
                raise RuntimeError('ffmpeg 失败: ' + (proc.stderr or '').strip()[-400:])
            size = os.path.getsize(out_path)
            with export_jobs_lock:
                EXPORT_JOBS[job].update(
                    state='done', path=out_path, size=size, count=len(lines),
                    elapsed=round(time.time() - EXPORT_JOBS[job]['t0'], 1),
                    msg=f'已合成 {len(lines)} 片（用时 {EXPORT_JOBS[job]["elapsed"]}s）')
        except Exception as e:
            with export_jobs_lock:
                EXPORT_JOBS[job].update(state='error', msg=str(e)[:400],
                                        elapsed=round(time.time() - EXPORT_JOBS[job]['t0'], 1))
        finally:
            try:
                os.remove(list_path)
            except OSError:
                pass

    threading.Thread(target=_run, daemon=True).start()
    print(f'[导出] {state.name} ch{channel} 开始合成 {start}-{end}'
          f'（{len(segs)} 片，约 {total / 1048576:.0f}MB）', ymd())
    return {'ok': True, 'job': job, 'count': len(segs), 'total_mb': round(total / 1048576, 1)}


@app.route('/api/export/status')
def api_export_status():
    job = request.args.get('job', '')
    with export_jobs_lock:
        info = EXPORT_JOBS.get(job)
        if not info:
            return {'ok': False, 'msg': '任务不存在'}, 404
        d = dict(info)
    if d['state'] == 'running':
        d['elapsed'] = round(time.time() - d['t0'], 1)
    return {'ok': True, **d}


@app.route('/api/export/download')
def api_export_download():
    job = request.args.get('job', '')
    with export_jobs_lock:
        info = dict(EXPORT_JOBS.get(job) or {})
    if not info or info.get('state') != 'done':
        return '导出任务不存在或未完成', 404
    if not os.path.isfile(info.get('path', '')):
        return '导出文件已被删除', 404
    return send_from_directory(os.path.dirname(info['path']),
                               os.path.basename(info['path']), as_attachment=True)


@app.route('/api/export/delete', methods=['POST'])
def api_export_delete():
    data = request.get_json(force=True)
    job = str(data.get('job', ''))
    with export_jobs_lock:
        info = EXPORT_JOBS.pop(job, None)
    if not info:
        return {'ok': False, 'msg': '任务不存在'}, 404
    if info.get('path'):
        try:
            os.remove(info['path'])
        except OSError:
            pass
    return {'ok': True}


@app.route('/<int:channel>/m3u8')
@timing_decorator('')
def generate_m3u8(channel):
    state = get_channel_state(channel)
    if not state:
        return f"频道 {channel} 未找到。", 404
    state.reqStamp = time.time()
    TD = state.td()
    header_only = f'#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:{TD}\n'

    with state.lock:
        if not state.ids:
            state.m3u8_content = header_only
            hls_log_write(f'ch{channel} m3u8 请求：缓存为空',
                          key=f'empty{channel}', min_interval=30)
            return m3u8_response(header_only)
        now = time.time()

        # 播放锚点定位：锚点失效（首次开播/被清理/回绕重置）→ 从最旧分片开播
        anchor_ok = False
        if state.anchor_seq:
            i = bisect.bisect_left(state.ids, state.anchor_seq)
            if i < len(state.ids) and state.ids[i] == state.anchor_seq:
                anchor_ok = True
        if not anchor_ok:
            sidx = 0
            state.anchor_pos = 0.0
            state.anchor_stamp = now
        else:
            # 浮点播放头：按真实时间连续推进，推进周期 = TD - M3U8_PACE_LEAD（常数，
            # 不依赖任何测量值）。供给速率 1/(TD-1) 片/秒 > 消耗速率（真实片长 ≤ TD），
            # 缓冲只涨不跌。旧逻辑 elapsed//TD 每轮把不足一片的余量丢弃，供给恒略慢
            # 于消耗，缓冲单调失血 2~5 分钟耗尽卡顿——2026-12-18 Q8400 实测根因
            # 整数位置回正：anchor_pos 是 ids 列表索引，而索引是漂移坐标——清理线
            # 从头部 pop 删 N 片后，同一个索引值指向的内容左移了 N。若沿用旧整数部分，
            # 播放头凭空前跳 N 片，下一次"看完即删"按新 anchor_seq 又多删 N 片，
            # 形成正反馈（2026-12-19 实测 90 秒误删约 120 片）。因此整数位置每次
            # 以 anchor_seq 的 id 实时查索引为准（即上面的 bisect 结果 i），浮点
            # 只保留小数余量记账，头部删多少都自动回正
            state.anchor_pos = i + (state.anchor_pos - int(state.anchor_pos))
            elapsed = max(0.0, now - state.anchor_stamp) if state.anchor_stamp else 0.0
            pace = max(1.0, TD - M3U8_PACE_LEAD)
            # 单次推进上限 = K 片：长间隔请求（离散 curl/偶发点开）不允许播放头
            # 跳到录制边缘，否则"看完即删"清理会把播放头之前的缓存整段误删
            # （2026-12-19 实测：一次隔了半小时的 curl 触发误删 373 片）。
            # 正常观众轮询间隔 ~5s 远小于上限 K×pace，不受影响
            state.anchor_pos += min(elapsed, TS_NUM_PER_REQUEST * pace) / pace
            # 贴边等待：播放头最多顶到"边缘窗口起点"，追平录制边缘就停住不越过，
            # 清单保持满窗（SAME 响应会让 hls.js 自动加快轮询，新片一到即恢复）
            edge_pos = max(0, len(state.ids) - TS_NUM_PER_REQUEST)
            if state.anchor_pos > edge_pos:
                state.anchor_pos = float(edge_pos)
            state.anchor_stamp = now
            sidx = int(state.anchor_pos)

        if sidx >= len(state.ids):
            # 追上录制边缘（或录制已停止播完）：画面停住，不触发重录
            hls_log_write(f'ch{channel} m3u8 请求：追上录制边缘，画面停住（播放头={state.playhead_seq}）',
                          key=f'edge{channel}', min_interval=30)
            return m3u8_response(state.m3u8_content or header_only)

        serve = state.ids[sidx:sidx + TS_NUM_PER_REQUEST]
        tmpList = ['#EXTM3U', '#EXT-X-VERSION:3',
                   f'#EXT-X-TARGETDURATION:{TD}',
                   f'#EXT-X-MEDIA-SEQUENCE:{serve[0]}']
        # EXTINF 写满声明片长：hls.js 轮询间隔只看 TARGETDURATION，EXTINF 满额
        # 不影响供给节奏（2026-12-18 实测），时长统计/进度条也更准
        extinf = TD
        disc_n = 0
        for k, fid in enumerate(serve):
            tmpList.append(f'#EXTINF:{extinf:.6f},')
            tmpList.append(state.fn[fid])
            if state.id_lianxu and k < len(serve) - 1 and serve[k + 1] != fid + 1:
                # 序号命名源：永久缺号（下载失败/录制重启间隙）跳变处插 DISCONTINUITY
                # 时间戳命名源（id_lianxu=False）跳过检查，不打标签
                tmpList.append('#EXT-X-DISCONTINUITY')
                disc_n += 1
                hls_log_write(f'ch{channel} 序号跳变 {fid}->{serve[k + 1]}，插 DISCONTINUITY')

        state.anchor_seq = serve[0]
        state.anchor_stamp = now
        state.playhead_seq = serve[-1]
        state.m3u8_content = '\n'.join(tmpList)
        content = state.m3u8_content
        n_serve = len(state.ids) - sidx - len(serve)  # serve 之后还剩的量

    hls_log_write(f'ch{channel} m3u8 下发 [{serve[0]}..{serve[-1]}] '
                  f'断档标签={disc_n} 存量={len(state.ids)} 边缘余量={n_serve}')
    print(f'{state.name} ch{channel} 下发 {len(serve)} 片 [{serve[0]}..{serve[-1]}] '
          f'存量 {len(state.ids)} 播放头={state.playhead_seq}')
    return m3u8_response(content)


@app.route('/<int:channel>/<regex(".*\\.ts"):filename>')
@timing_decorator('')
def proxy(channel, filename):
    state = get_channel_state(channel)
    if not state:
        return f"频道 {channel} 未找到。", 404
    state.reqStamp = time.time()
    if not re.fullmatch(r'\d+\.ts', filename):
        return '非法文件名', 400
    # HDD 扁平目录：频道根目录 + 文件名直接拼（路径 = 固定规则，无目录查找）
    path = os.path.join(state.hdd_dir, filename)
    if os.path.isfile(path):
        resp = send_from_directory(state.hdd_dir, filename)
    else:
        # ramdisk 兜底（搬运延迟窗口内可能还没落 HDD）
        wdir = state.watch_dir()
        if os.path.isfile(os.path.join(wdir, filename)):
            resp = send_from_directory(wdir, filename)
        else:
            # 索引即时修正：索引说有、磁盘没有 → 删该索引行
            db_delete(channel, [filename])
            hls_log_write(f'ch{channel} ts 404 {filename}（索引已即时修正）')
            return '分片不存在', 404
    resp.headers['Content-Type'] = 'video/MP2T'
    resp.headers['Access-Control-Allow-Origin'] = '*'
    return resp


@app.route('/<int:channel>/stats')
def stats(channel):
    state = get_channel_state(channel)
    if not state:
        return f"频道 {channel} 未找到。", 404
    in_win, remaining = window_state(state.windows)
    proc, elapsed = find_m3u8dl_process(state.channel)
    lines = [
        f'频道: {state.name} (ch{state.channel})',
        f'预录窗口: {state.recordWindows or "(未配置)"}  当前{"在窗口内" if in_win else "不在窗口内"}  剩余 {remaining:.0f}s',
        f'录制进程: {"运行中 %.0fs" % elapsed if proc else "未运行"}',
        f'HDD 分片: {len(state.ids)} / 上限 {state.max_segments()} (keepHours={state.keep_hours}h, TD={state.td()}s)',
        f'HDD 目录: {state.hdd_dir}',
        f'ramdisk 中转: {state.watch_dir()}',
        f'播放头(最后已下发 seq): {state.playhead_seq}',
        f'最后点播: {datetime.fromtimestamp(state.reqStamp).strftime("%H:%M:%S") if state.reqStamp else "无"}  点播中: {"是" if state.watched() else "否"}',
    ]
    return '\n'.join(lines)


# ================= 其它工具与入口 =================

def get_external_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("1.1.1.1", 80))
        return s.getsockname()[0]
    except Exception:
        return None
    finally:
        s.close()


def kill_process_by_name(process_name):
    for proc in psutil.process_iter(['name']):
        if proc.info['name'] == process_name:
            proc.kill()
            print(f'进程 {process_name} 已被结束。')


def get_best_stream_url(m3u8_url, proxy):
    proxies = {"http": proxy, "https": proxy} if proxy else None
    response = requests.get(m3u8_url, verify=False, timeout=8.0, proxies=proxies)
    lines = response.text.splitlines()
    best_bandwidth = 0
    best_url = ""
    bandwidth = None
    for line in lines:
        if line.startswith("#EXT-X-STREAM-INF"):
            attributes = line.split(",")
            bandwidth = int([attr.split("=")[1] for attr in attributes if "BANDWIDTH" in attr][0])
        elif line and bandwidth and not line.startswith("#"):
            full_url = urljoin(m3u8_url, line)
            if bandwidth > best_bandwidth:
                best_bandwidth = bandwidth
                best_url = full_url
    return best_url if best_url else m3u8_url


_exiting = False            # 优雅退出流程进行中（再按一次 Ctrl+C → 立即强杀）


def signal_handler(sig, frame):
    global exit_flag, _exiting
    if _exiting:
        print('\n强制终止！', flush=True)
        os._exit(1)         # 第二次 Ctrl+C：瞬间退出，不再做任何善后
    _exiting = True
    exit_flag = True
    print('\n正在退出：结束录制进程、搬运收尾中…请勿重复按（再按一次立即强制终止）', ymd(), flush=True)
    try:
        n = _kill_all_recorders()   # 杀掉全部录制进程，不留孤儿
        if n:
            print(f'已结束 {n} 个录制进程', ymd(), flush=True)
    except Exception:
        pass
    # 给搬运线程留一轮收尾时间：把 ramdisk 里就绪的分片搬进 HDD（搬运轮询默认 2.5s）
    try:
        time.sleep(min(TRANSFER_INTERVAL * 2, 5))
    except Exception:
        time.sleep(3)
    sys.exit(0)


signal.signal(signal.SIGINT, signal_handler)

# ---- 关闭控制台窗口/注销/关机：Windows 只给约 5 秒善后，只做最要紧的事 ----
import ctypes
from ctypes import wintypes

_handler_ref = None         # 防 GC：ctypes 回调必须保持引用，否则被回收后触发崩溃


def _console_close_handler(event_type):
    try:
        _kill_all_recorders()
    except Exception:
        pass
    return False            # False = 交还 Windows 继续默认终止流程


if os.name == 'nt':
    _handler_ref = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.DWORD)(_console_close_handler)
    ctypes.windll.kernel32.SetConsoleCtrlHandler(_handler_ref, True)
    # 只压制自家进程树的 WER 崩溃弹窗：错误模式位被子进程继承（N_m3u8DL-RE 及其
    # conhost 同样生效），下载器 fail-fast 硬崩不再弹"系统错误"框——死因自有我们的
    # 退出日志记录。全系统其他程序的弹窗不受影响；POSIX/容器本无此弹窗，跳过
    ctypes.windll.kernel32.SetErrorMode(0x0002)   # SEM_NOGPFAULTERRORBOX


if __name__ == '__main__':
    print("启动目录:", startup_directory)

    # 单实例保护：Windows 下 Flask/SO_REUSEADDR 允许双绑同一端口，
    # 双实例会并行写 tasks.json 互相覆盖（配置损坏帮凶之一），起服务前先探活
    config_file_path = CONFIG_FILE
    if not os.path.exists(config_file_path):
        print(f"The {config_file_path} file does not exist.")
        sys.exit(0)
    _pre_cfg = _load_json_with_bak(config_file_path)
    _pre_port = _pre_cfg.get('PROXY_PORT', 8000)
    import socket as _socket
    _probe = _socket.socket()
    _probe.settimeout(1.5)
    try:
        _probe.connect(('127.0.0.1', _pre_port))
        _probe.close()
        print(f'!!! 端口 {_pre_port} 已有 LateTV 在运行，本实例拒绝启动（防止双实例并行写配置）。'
              f'如确需重启，请用网页"重启程序"按钮或结束旧进程。')
        sys.exit(1)
    except OSError:
        pass
    finally:
        _probe.close()

    config = load_config(config_file_path)

    PROXY_PORT = config.get('PROXY_PORT', 8000)
    M3U8DL_EXE = config.get('M3U8DL_EXE', '') or ('N_m3u8DL-RE.exe' if os.name == 'nt' else 'N_m3u8DL-RE')
    # 同一份 latetv.json 双平台通用：POSIX 下配了 .exe 且本地不存在时自动去掉后缀
    if os.name != 'nt' and M3U8DL_EXE.endswith('.exe') and not os.path.isfile(prog_path(M3U8DL_EXE)):
        M3U8DL_EXE = M3U8DL_EXE[:-4]
    M3U8DL_PROCESS_TIMEOUT = config.get('M3U8DL_PROCESS_TIMEOUT', 650)
    DOWNLOAD_FORCE = config.get('DOWNLOAD_FORCE', False)      # 旧字段，兼容保留（不使用）
    M3U8DL_EXTRA_PARAM = config.get('M3U8DL_EXTRA_PARAM', '')
    RAMDISK_ROOT = data_path(config.get('RAMDISK_ROOT', 'fhwstemp'))
    HDD_ROOT = data_path(config.get('HDD_DIR', 'hdd_cache'))
    SAVE_DIR = data_path(config.get('SAVE_DIR', 'fhwszw'))   # 下载器 save-dir（成品目录）
    TRANSFER_INTERVAL = float(config.get('TRANSFER_INTERVAL', 2.5))
    TRANSFER_WARN_MB = float(config.get('TRANSFER_WARN_MB', 300))
    TRANSFER_CRITICAL_MB = float(config.get('TRANSFER_CRITICAL_MB', 800))
    WATCH_INTERVAL = int(config.get('WATCH_INTERVAL', 120))
    PLAY_BUFF_KEEP = int(config.get('PLAY_BUFF_KEEP', 10))
    THREAD_COUNT_DEFAULT = int(config.get('THREAD_COUNT_DEFAULT', 4))
    KEEP_HOURS_DEFAULT = float(config.get('KEEP_HOURS_DEFAULT', 4))
    FREE_MIN_GB = float(config.get('FREE_MIN_GB', 5))
    MAX_RECORD_PROCS = int(config.get('MAX_RECORD_PROCS', 6))
    TRANSFER_BATCH_HDD_MIN = int(config.get('TRANSFER_BATCH_HDD_MIN', 100))
    TRANSFER_BATCH_AGE_SEC = int(config.get('TRANSFER_BATCH_AGE_SEC', 180))
    SHRINK_RESERVE = int(config.get('SHRINK_RESERVE', 60))
    STUCK_KILL_SEC = int(config.get('STUCK_KILL_SEC', 40))
    STUCK_KILL_MIN_ELAPSED = int(config.get('STUCK_KILL_MIN_ELAPSED', 90))
    PROC_CACHE_INTERVAL = float(config.get('PROC_CACHE_INTERVAL', 2))
    QUICK_FAIL_SEC = int(config.get('QUICK_FAIL_SEC', 60))
    BACKOFF_BASE_SEC = int(config.get('BACKOFF_BASE_SEC', 15))
    BACKOFF_MAX_SEC = int(config.get('BACKOFF_MAX_SEC', 300))
    WRAP_CONFIRM_COUNT = int(config.get('WRAP_CONFIRM_COUNT', 200))

    m3u8url = f"http://127.0.0.1:{PROXY_PORT}/[频道]/m3u8"
    print("启动本地播放器vlc，打开:", m3u8url)
    kill_process_by_name(M3U8DL_EXE)

    threading.Timer(3, lambda: subprocess.Popen(
        ['start', f"http://{get_external_ip()}:{PROXY_PORT}/"], shell=True) if os.name == 'nt' else None).start()

    start_all_monitoring()  # 启动录制/搬运/清理/对账线程
    app.run(host='0.0.0.0', port=PROXY_PORT, debug=False)
