"""做种守卫插件。

检测三类做种异常并持续追踪：
1. 无效做种：下载器中存在已完成/应做种的任务，但本地文件已丢失或任务报错，实际无法做种；
2. 孤儿源文件：本地下载目录中存在文件，但所有启用下载器都没有对应的做种任务；
3. 红种（做种任务 tracker 全部通告失败），只有两类：
   · 个别红种：单个任务失败，不管失败原因（超时/DNS/证书/403/无此种子等）一律计入，
     连续 N 天按配置删除，源文件无其它正常辅种覆盖时连同源文件一起删除
     （覆盖按任务文件清单交集判定，同路径/跨下载器/目录对单文件的辅种均可识别）；
   · 整站红种：该站任务 ≥90% 连不上、且直接访问站点域名确认不可达（两级判定），
     不按个别红种处置，进跟踪表每 7 天提醒；可选开启超期删除，连续失联达到
     自定义天数后删除该站全部种子任务（文件按正常种子覆盖判定）。

三类异常均按"连续 N 天"宽限期追踪，达标后按配置的动作处理（仅通知 / 移动 / 删除）。
检测只支持具备 tracker 状态数据源的 qBittorrent 与 Transmission；其它类型下载器
（如 rTorrent）红种判定不可靠，整机拉黑跳过检测，但其任务路径仍纳入孤儿覆盖保护。
安全设计：下载器连接失败时本轮直接跳过对应下载器，绝不把任何文件误判为孤儿；
红种占做种数达 80% 阈值时判定站点/网络级故障，自动保护不处置；
整站红种（两级判定确认站点不可达）不按个别红种处置，每 7 天提醒一次。
"""

import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from apscheduler.triggers.cron import CronTrigger

from app.core.config import settings
from app.core.event import eventmanager, Event
from app.log import logger
from app.plugins import _PluginBase
from app.schemas.types import EventType, NotificationType
from app.adapters.network.http import RequestUtils


class SeedSourceGuard(_PluginBase):
    """做种守卫插件。"""

    plugin_name = "做种守卫Q自用版"
    plugin_desc = ("检测本地源文件是否有下载器在做种、下载器是否存在文件丢失的无效做种或"
                   "tracker 全部失败的做种任务；连续N天异常可通知或按策略处置，杜绝无效做种与孤儿文件。")
    plugin_icon = "https://raw.githubusercontent.com/q10710/MoviePilot-Plugins/main/icons/seedsourceguard.png"
    plugin_version = "1.1.34"
    plugin_label = "下载管理"
    plugin_author = "Q"
    author_url = "https://github.com/q10710"
    plugin_config_prefix = "seedsourceguard_"
    plugin_order = 66
    auth_level = 1

    # 状态字段默认值
    _enabled: bool = False
    _notify: bool = True
    _scan_times: int = 2
    _clean_days: int = 7
    _cron: str = "15 3,15 * * *"
    _days: int = 14  # 内部计数阈值 = 每日扫描次数 × 清理宽限天数，按实际扫描轮次累计
    _scan_dirs: List[str] = []
    _exclude_keys: List[str] = []
    _downloaders: List[str] = []
    _max_depth: int = 3
    _no_seed_action: str = "notify"
    _invalid_action: str = "notify"
    _red_action: str = "delete"
    _move_path: str = ""
    _allow_delete: bool = False
    # 整站红种：该站任务 ≥90% 连不上且域名探测确认不可达时，不按个别红种处置
    _skip_unreachable: bool = True
    # 整站失联提醒：连续失联达到该天数后开始提醒，此后每 7 天再提醒一次（0 表示不提醒）
    _site_offline_alert_days: int = 7
    # 整站失联超期删除：独立开关（默认关闭）；开启后连续失联达到设定天数即删除该站全部种子任务
    _site_offline_delete: bool = False
    # 整站失联超期删除天数：0 表示永不删除（仅提醒）；填 30/50 等自定义天数
    _site_offline_delete_days: int = 0
    # 非全补全：发现带「非全」标签的任务时，自动把跳过文件恢复为普通下载
    _autofix_enabled: bool = True
    _autofix_tag: str = "非全"
    # 非全补全独立巡检间隔（分钟）：与红种检测解耦，高频轻量执行
    _AUTOFIX_INTERVAL_MINUTES: int = 15
    # 非全补全独立防重入锁：与主检测的 _running 分开，互不挤占
    _autofix_running: bool = False

    # 红种做种保护：单下载器红种占做种候选数比例达标时视为站点/网络故障，本轮只通知不处置
    _RED_PROTECT_RATIO: float = 0.8
    # qBittorrent 需逐任务查询 tracker 状态，任务数超过该上限时跳过红种检测
    _QB_TRACKER_QUERY_LIMIT: int = 500
    # 判定「整站红种（失联）」的失败占比门槛：该域名下任务 ≥90% 连不上才做域名探测
    # （2026-10-03 去掉「不少于 3 个任务」门槛，只有 1-2 个任务的小站同样适用）
    _SITE_FAIL_RATIO: float = 0.9
    # 站点连通性二次验证的单次探测超时（秒）
    _PROBE_TIMEOUT: int = 8

    # tracker 失败原因归类（小写匹配）：
    # ① 站点/链路不可达（含换域名、站点维护、DNS 失效、TLS 失败）→ 属于「连不上」，
    #    只有在整站种子全部连不上、且站点连通性二次验证确认不可达时才豁免；
    # ② 站点有应答（「无此种子」、403/405 等）→ 一律算红种，照常计入轮次并处置。
    _UNREACHABLE_HINTS = (
        "could not connect", "connection refused", "connection timed out",
        "timed out", "timeout", "unable to resolve", "no route to host",
        "network is unreachable", "ssl", "certificate", "tls", "handshake",
        "connection reset", "name resolution", "name or service not known",
        "host not found",
    )
    _DEAD_HINTS = (
        "not registered", "unregistered", "torrent not exists", "torrent not found",
        "no such torrent", "torrent does not exist", "http response 404",
    )

    # 下载中/排队下载等不应视为异常的状态（文件未就绪）
    _IGNORE_STATES = {
        "downloading", "stalleddl", "metadl", "forceddl",
        "checkingdl", "queueddl", "stoppeddl", "pauseddl",
        "moving", "allocating", "checkingresumedata", "queued",
    }
    # 应立即判为无效做种的任务状态（报错或文件缺失）
    _INVALID_STATES = {"error", "missingfiles", "missing", "uploaderror"}
    # 应处于做种/保种的任务状态
    _HOLD_STATES = {
        "uploading", "forcedup", "queuedup", "stoppedup", "stalledup",
        "pausedup", "checkingup", "seeding", "seed_pending",
        "completed", "finished", "paused", "stopped", "checking",
    }

    _downloader_helper = None

    def init_plugin(self, config: dict = None) -> None:
        """根据插件配置初始化运行状态。"""
        self.stop_service()
        # 防重入锁：定时任务与手动命令可能并发触发两轮检测，
        # 并发会竞争 days 计数并对同一任务重复删除
        self._running = False
        self._enabled = False
        if not config:
            return
        self._enabled = bool(config.get("enabled"))
        self._notify = bool(config.get("notify", True))
        # 扫描频率与清理宽限分开配置：每日扫描次数决定 cron，宽限天数 × 每日次数 = 扫描轮次阈值
        scan_times = int(config.get("scan_times") or 0)
        clean_days = int(config.get("clean_days") or 0)
        if scan_times >= 1 and clean_days >= 1:
            self._scan_times = min(scan_times, 6)
            self._clean_days = clean_days
        else:
            # 旧配置迁移：从 cron 反推每日次数，天数 = 原轮次阈值 ÷ 每日次数
            old_cron = str(config.get("cron") or "")
            old_days = int(config.get("days") or 0)
            times = self._times_from_cron(old_cron)
            self._scan_times = max(1, min(times, 6))
            self._clean_days = max(1, (old_days or 14) // self._scan_times)
        self._cron = self._build_cron(self._scan_times)
        self._days = self._scan_times * self._clean_days
        self._max_depth = int(config.get("max_depth") or 3)
        if self._max_depth < 1:
            self._max_depth = 1
        self._scan_dirs = self._split_lines(config.get("scan_dirs"))
        self._exclude_keys = self._split_lines(config.get("exclude_dirs"))
        # 下载器多选：新版配置存数组，旧版是逗号分隔字符串，两种格式都兼容
        raw_downloaders = config.get("downloaders")
        if isinstance(raw_downloaders, (list, tuple)):
            self._downloaders = [str(name).strip() for name in raw_downloaders
                                 if str(name).strip()]
        else:
            self._downloaders = self._split_comma(raw_downloaders)
        self._no_seed_action = str(config.get("no_seed_action") or "notify")
        self._invalid_action = str(config.get("invalid_action") or "notify")
        self._red_action = str(config.get("red_action") or "delete")
        self._move_path = str(config.get("move_path") or "").strip()
        self._allow_delete = bool(config.get("allow_delete"))
        # 缺省开启：站点失联/换域名属于站侧或链路问题，不该当红种删掉本地文件
        self._skip_unreachable = bool(config.get("skip_unreachable", True))
        # 整站失联提醒天数：0 或不填表示不提醒（默认 7 天，之后每 7 天一次）
        try:
            raw_alert_days = config.get("site_offline_alert_days")
            # 显式区分「未填」与「填 0」：填 0 表示关闭提醒，不能被 or 回落成默认 7
            self._site_offline_alert_days = (max(0, int(raw_alert_days))
                                             if raw_alert_days not in (None, "") else 7)
        except (TypeError, ValueError):
            self._site_offline_alert_days = 7
        # 整站失联超期删除：独立开关，默认关闭；关闭时维持只提醒不处置
        self._site_offline_delete = bool(config.get("site_offline_delete"))
        # 超期天数自定义（30/50 等），0 或不填 = 永不删除只提醒
        try:
            self._site_offline_delete_days = max(0, int(config.get("site_offline_delete_days") or 0))
        except (TypeError, ValueError):
            self._site_offline_delete_days = 0
        # 非全补全：开关与标签名；标签名需与下载器助手的「非全选标签」一致才能联动
        self._autofix_enabled = bool(config.get("autofix_enabled", True))
        self._autofix_tag = str(config.get("autofix_tag") or "非全").strip()

    @staticmethod
    def _build_cron(times: int) -> str:
        """根据每日扫描次数生成 cron（分钟固定 15 分）。"""
        hours = {1: "3", 2: "3,15", 3: "3,11,19", 4: "3,9,15,21",
                 5: "3,7,11,15,19", 6: "3,7,11,15,19,23"}.get(int(times), "3,15")
        return f"15 {hours} * * *"

    @staticmethod
    def _times_from_cron(cron: str) -> int:
        """从 cron 的小时字段反推每日扫描次数。"""
        try:
            hour_part = str(cron or "").split()[1]
            count = len([h for h in hour_part.split(",") if h.strip()])
            return max(1, count) if count else 1
        except Exception:
            return 1

    # ── 基础接口 ──────────────────────────────────────────────

    def get_state(self) -> bool:
        """获取插件启用状态。"""
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """返回插件远程命令列表。"""
        return [
            {
                "cmd": "/seed_guard_check",
                "event": EventType.PluginAction,
                "desc": "做种守卫：立即检测（不处置）",
                "category": "下载管理",
                "data": {"action": "check"},
            },
            {
                "cmd": "/seed_guard_run",
                "event": EventType.PluginAction,
                "desc": "做种守卫：立即检测并处置",
                "category": "下载管理",
                "data": {"action": "run"},
            },
        ]

    def get_api(self) -> List[Dict[str, Any]]:
        """返回插件 API 列表。"""
        return []

    def get_form(self) -> Tuple[Optional[List[dict]], Dict[str, Any]]:
        """返回插件配置表单与默认配置。

        2026-10-27 界面改版（仅展示层）：配置按「基础设置 / 检测范围 / 处置策略 /
        整站失联」四区分组；参与检测的下载器由手填文本框改为动态多选下拉，
        选项实时读取 MoviePilot 已配置的下载器（配置几个即可选几个，留空＝检测全部）。
        """
        # 动态读取已配置下载器作为多选下拉项（通用：配了几个就能选几个）；
        # 取不到时回退空列表，下拉留空＝检测全部。
        try:
            from app.helper.downloader import DownloaderHelper
            downloader_items = [
                {"title": name, "value": name}
                for name in (DownloaderHelper().get_configs() or {}).keys()
            ]
        except Exception as err:
            logger.warning(f"做种守卫：读取已配置下载器失败，多选列表暂为空：{err}")
            downloader_items = []
        # 一个下载器都读不到时给出明确指引，避免用户对着空下拉困惑
        downloader_hint = ("不选则检测全部已配置下载器；配置了几个下载器就能选几个"
                           if downloader_items else
                           "未读取到已配置的下载器，请先在「系统设置 - 下载器」中完成配置，本下拉会自动列出")

        def _section(title: str, icon: str) -> dict:
            """配置分区标题：浅色背景条 + 图标 + 文字，四个分区一眼分得开。"""
            return {
                "component": "div",
                "props": {
                    "class": "d-flex align-center mt-4 mb-2 px-3 py-2 rounded-lg",
                    "style": ("background: rgba(99,102,241,0.07); "
                              "border: 1px solid rgba(99,102,241,0.16);"),
                },
                "content": [
                    {"component": "VIcon",
                     "props": {"size": 18, "class": "mr-2",
                               "style": "color: #6366f1;"},
                     "text": icon},
                    {"component": "span",
                     "props": {"class": "text-subtitle-2 font-weight-bold"},
                     "text": title},
                ],
            }

        return [
            {
                "component": "VForm",
                "content": [
                    _section("基础设置", "mdi-cog-outline"),
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enabled",
                                            "label": "启用插件",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "notify",
                                            "label": "异常通知",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "allow_delete",
                                            "label": "允许删除/移动处置",
                                            "hint": "关闭时即使配置了删除动作也仅提示",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "scan_times",
                                            "label": "每日扫描次数",
                                            "hint": ("扫描时间自动均布：1 次 03:15；2 次 03:15/15:15；"
                                                     "3 次 03/11/19；4 次 03/09/15/21"),
                                            "persistent-hint": True,
                                            "items": [
                                                {"title": "每天 1 次", "value": 1},
                                                {"title": "每天 2 次", "value": 2},
                                                {"title": "每天 3 次", "value": 3},
                                                {"title": "每天 4 次", "value": 4},
                                            ],
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "clean_days",
                                            "label": "清理宽限天数",
                                            "type": "number",
                                            "hint": ("连续 N 天仍异常才处置；按实际扫描轮次累计"
                                                     "（N × 每日次数），关机/停用期不计数"),
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    _section("检测范围", "mdi-folder-search-outline"),
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "downloaders",
                                            "label": "参与检测的下载器",
                                            "multiple": True,
                                            "chips": True,
                                            "clearable": True,
                                            "hint": downloader_hint,
                                            "persistent-hint": True,
                                            "items": downloader_items,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "max_depth",
                                            "label": "目录探测深度",
                                            "type": "number",
                                            "hint": "默认 3，一般无需修改",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "scan_dirs",
                                            "label": "扫描的下载/整理目录",
                                            "rows": 3,
                                            "hint": "每行一个 MoviePilot 下载保存目录（即会整理入库的目录），自动向下探测资源层；仅检测这些目录下的文件是否无做种任务",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "exclude_dirs",
                                            "label": "排除目录关键词",
                                            "rows": 3,
                                            "hint": "每行一个关键词，目录名或路径包含即跳过，如 音乐、儿童",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    _section("处置策略", "mdi-shield-alert-outline"),
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "no_seed_action",
                                            "label": "孤儿源文件处置",
                                            "items": [
                                                {"title": "仅通知", "value": "notify"},
                                                {"title": "移动到回收目录", "value": "move"},
                                                {"title": "删除文件", "value": "delete"},
                                            ],
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "invalid_action",
                                            "label": "无效做种处置",
                                            "items": [
                                                {"title": "仅通知", "value": "notify"},
                                                {"title": "删除任务(保留文件)", "value": "delete_torrent"},
                                                {"title": "删除任务(无其它辅种时连同源文件删除)", "value": "delete_all"},
                                            ],
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "move_path",
                                            "label": "回收目录",
                                            "hint": "移动处置的目标目录",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "red_action",
                                            "label": "个别红种处置",
                                            "items": [
                                                {"title": "仅通知", "value": "notify"},
                                                {"title": "删除种子(无其它辅种时连同源文件删除)", "value": "delete"},
                                            ],
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": ("个别红种＝单个任务 tracker 全部失败（不看原因）；"
                                                     "整站红种＝该站 ≥90% 连不上且站点域名不可达，"
                                                     "转下方「整站失联」管理。删除时源文件若还有其它正常辅种覆盖，"
                                                     "只删任务保留文件。"),
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    _section("整站失联", "mdi-lan-disconnect"),
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "skip_unreachable",
                                            "label": "整站红种判定（整站失联，建议开启）",
                                            "hint": ("该站 ≥90% 任务连不上、且站点域名也访问不到时判为整站红种："
                                                     "该站种子不按个别红种删，改为按天数跟踪；站点恢复后自动移出。"),
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "site_offline_alert_days",
                                            "label": "整站失联提醒天数",
                                            "type": "number",
                                            "hint": ("连续失联达到该天数后发第一次提醒，之后每 7 天提醒一次；"
                                                     "填 0 表示不提醒。"),
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "site_offline_delete",
                                            "label": "整站失联超期删除",
                                            "hint": ("默认关闭；开启后某站连续失联达到右侧天数，"
                                                     "自动删除该站全部种子任务。"),
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "site_offline_delete_days",
                                            "label": "超期删除天数",
                                            "type": "number",
                                            "hint": "填 0 表示永不删除，只提醒。",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": ("安全兜底：下载器连不上或取不到任务时本轮自动跳过，"
                                                     "绝不把任何文件判为孤儿；红种占做种数 80% 以上只通知不处置；"
                                                     "删除/移动需连续 N 次扫描仍异常且「允许删除」开关已打开。"
                                                     "详细判定口径见插件数据页底部说明。"),
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    _section("非全补全", "mdi-select-all"),
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "autofix_enabled",
                                            "label": "启用非全补全",
                                            "hint": ("每 15 分钟巡检一次：发现带非全标签的种子，"
                                                     "自动恢复其跳过文件下载；补齐后标签由下载器助手自动摘除，"
                                                     "避免部分下载导致红种与反复重下。"),
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "autofix_tag",
                                            "label": "非全标签名",
                                            "hint": "需与下载器助手的「非全选标签」保持一致才能联动。",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "notify": True,
            "scan_times": 2,
            "clean_days": 7,
            # 默认值保持通用：不预置任何本机路径或个人目录名，扫描目录由用户按自身环境填写
            "scan_dirs": "",
            "exclude_dirs": "音乐\nmusic\n儿童\nflac\nape\nwav",
            "downloaders": [],
            "max_depth": 3,
            "no_seed_action": "notify",
            "invalid_action": "notify",
            "red_action": "delete",
            "move_path": "",
            "allow_delete": False,
            "skip_unreachable": True,
            "site_offline_alert_days": 7,
            "site_offline_delete": False,
            "site_offline_delete_days": 0,
            "autofix_enabled": True,
            "autofix_tag": "非全",
        }

    def get_page(self) -> Optional[List[dict]]:
        """返回插件数据页：运行概览与异常明细（2026-09-17 按统一界面标准改版，仅展示层）。"""
        if not self._enabled:
            return [{
                "component": "VAlert",
                "props": {
                    "type": "warning",
                    "variant": "tonal",
                    "density": "compact",
                    "prepend-icon": "mdi-alert-outline",
                    "text": "插件未启用。启用后会按周期扫描配置的下载/整理目录，检查孤儿源文件、无效做种与红种（个别/整站）。",
                },
            }]

        state = self.get_data("state") or {}
        no_seed = state.get("no_seed_active") or []
        invalid = state.get("invalid_active") or []
        red = state.get("red_active") or []
        red_exempt = state.get("red_exempt_active") or []
        site_offline = state.get("site_offline_active") or []
        unavailable = state.get("unavailable") or []
        last_run = state.get("last_run") or "尚未运行"
        handled = state.get("handled") or []
        total = len(no_seed) + len(invalid) + len(red) + len(unavailable)
        max_rows = 200

        accent, ok, warn, info_c, purple = "#6366f1", "#10b981", "#f59e0b", "#3b82f6", "#8b5cf6"

        def _rgba(hex_color: str, alpha: float) -> str:
            h = hex_color.lstrip("#")
            return f"rgba({int(h[0:2], 16)},{int(h[2:4], 16)},{int(h[4:6], 16)},{alpha})"

        def _tile(icon: str, color: str, size: int = 44) -> dict:
            return {
                "component": "div",
                "props": {
                    "class": "d-flex align-center justify-center flex-shrink-0",
                    "style": (f"width: {size}px; height: {size}px; border-radius: 12px; "
                              f"background: {_rgba(color, 0.14)};"),
                },
                "content": [{
                    "component": "VIcon",
                    "props": {"size": int(size * 0.55), "style": f"color: {color};"},
                    "text": icon,
                }],
            }

        def _chip(text: str, icon: str, color: str) -> dict:
            return {
                "component": "VChip",
                "props": {"size": "small", "variant": "tonal", "color": color},
                "content": [
                    {"component": "VIcon", "props": {"size": 14, "class": "mr-1"}, "text": icon},
                    {"component": "span", "text": str(text)},
                ],
            }

        def _stat(value, label: str, hint: str, icon: str, color: str) -> dict:
            return {
                "component": "div",
                "props": {
                    "class": "d-flex align-center ga-3 h-100 pa-3",
                    "style": (f"background: {_rgba(color, 0.08)}; border: 1px solid {_rgba(color, 0.22)}; "
                              f"border-radius: 12px;"),
                },
                "content": [
                    _tile(icon, color, 40),
                    {
                        "component": "div",
                        "content": [
                            {"component": "div",
                             "props": {"class": "text-h5 font-weight-black", "style": "line-height: 1.1;"},
                             "text": str(value)},
                            {"component": "div", "props": {"class": "text-body-2 font-weight-medium"},
                             "text": label},
                            {"component": "div",
                             "props": {"class": "text-caption text-medium-emphasis",
                                       "style": "white-space: normal;"},
                             "text": hint},
                        ],
                    },
                ],
            }

        def _card(title: str, icon: str, color: str, count_text: str, count_color: str,
                  body: List[dict]) -> dict:
            return {
                "component": "VCard",
                "props": {"variant": "flat", "rounded": "xl", "class": "mb-3 overflow-hidden",
                          "style": "border: 1px solid rgba(128,128,128,0.18);"},
                "content": [
                    {"component": "div",
                     "props": {"class": "d-flex align-center ga-3 px-4 pt-4 pb-3"},
                     "content": [
                         _tile(icon, color, 34),
                         {"component": "div", "props": {"class": "text-subtitle-1 font-weight-bold"},
                          "text": title},
                         {"component": "VSpacer"},
                         _chip(count_text, "mdi-counter", count_color),
                     ]},
                    {"component": "VDivider"},
                    {"component": "VCardText", "props": {"class": "px-4 pt-3 pb-4"}, "content": body},
                ],
            }

        def _empty_alert(text: str) -> dict:
            return {
                "component": "VAlert",
                "props": {"type": "success", "variant": "tonal", "density": "compact",
                          "prepend-icon": "mdi-check-circle-outline", "text": text},
            }

        def _style_text(color: str) -> str:
            return f"color: {color};"

        def _scroll_table(headers: List[str], rows_in: List[dict], min_width: int = 720) -> dict:
            return {
                "component": "div",
                "props": {"style": "max-height: 420px; overflow: auto; scrollbar-width: thin;"},
                "content": [{
                    "component": "VTable",
                    "props": {"density": "comfortable", "hover": True,
                              "style": f"min-width: {min_width}px;"},
                    "content": [
                        {"component": "thead", "content": [{"component": "tr", "content": [
                            {"component": "th", "text": h} for h in headers
                        ]}]},
                        {"component": "tbody", "content": rows_in},
                    ],
                }],
            }

        def _footer(lines: List[str]) -> dict:
            return {
                "component": "div",
                "props": {"class": "d-flex ga-3 pa-3 mt-1",
                          "style": f"background: {_rgba(purple, 0.08)}; border-radius: 12px;"},
                "content": [
                    {"component": "VIcon",
                     "props": {"size": "small", "class": "mt-1", "style": _style_text(purple)},
                     "text": "mdi-information-outline"},
                    {"component": "div", "props": {"class": "text-caption", "style": "line-height: 1.7;"},
                     "content": [{"component": "div", "props": {"class": "font-weight-bold"},
                                  "text": lines[0]}]
                                + [{"component": "div", "text": line} for line in lines[1:]]},
                ],
            }

        action_text = {"notify": "仅通知", "move": "移动", "delete": "删除"}

        page: List[dict] = []

        # ① 概览头部
        page.append({
            "component": "VCard",
            "props": {"variant": "flat", "rounded": "xl", "class": "mb-4 overflow-hidden",
                      "style": "border: 1px solid rgba(128,128,128,0.18); position: relative;"},
            "content": [
                {"component": "div",
                 "props": {"class": "d-none d-sm-flex",
                           "style": (f"position: absolute; width: 180px; height: 180px; border-radius: 50%; "
                                     f"top: -70px; left: -50px; background: {_rgba(accent, 0.08)};")}},
                {"component": "div",
                 "props": {"class": "d-none d-sm-flex",
                           "style": (f"position: absolute; width: 220px; height: 220px; border-radius: 50%; "
                                     f"bottom: -120px; right: -60px; background: "
                                     f"{_rgba(ok if total == 0 else warn, 0.07)};")}},
                {
                    "component": "div",
                    "props": {"class": "pa-4", "style": "position: relative;"},
                    "content": [
                        {
                            "component": "div",
                            "props": {"class": "d-flex align-center ga-3"},
                            "content": [
                                _tile("mdi-shield-sync-outline" if total == 0 else "mdi-shield-alert-outline",
                                      ok if total == 0 else warn, 48),
                                {
                                    "component": "div",
                                    "content": [
                                        {"component": "div", "props": {"class": "text-h6 font-weight-bold"},
                                         "text": "做种守卫"},
                                        {"component": "div",
                                         "props": {"class": "text-caption text-medium-emphasis"},
                                         "text": ("一切正常：未发现孤儿文件、无效做种与红种"
                                                  if total == 0 else
                                                  f"共发现 {total} 项异常，连续 {self._days} 次扫描仍存在将按配置处置")},
                                    ],
                                },
                            ],
                        },
                        {"component": "VDivider", "props": {"class": "my-3"}},
                        {
                            "component": "div",
                            "props": {"class": "d-flex flex-wrap ga-2"},
                            "content": [
                                _chip(f"最近检测 {last_run}", "mdi-clock-outline", "primary"),
                                _chip(f"连续阈值 {self._days} 次扫描", "mdi-counter", "info"),
                                _chip(f"清理宽限 {self._clean_days} 天", "mdi-calendar-clock", "warning"),
                                _chip("删除开关 允许" if self._allow_delete else "删除开关 未允许",
                                      "mdi-delete-outline", "warning" if self._allow_delete else "success"),
                                _chip("通知 开启" if self._notify else "通知 关闭", "mdi-bell-outline",
                                      "success" if self._notify else "secondary"),
                            ],
                        },
                    ],
                },
            ],
        })

        # ② 统计卡片
        page.append({
            "component": "VRow",
            "props": {"dense": True, "class": "mb-4"},
            "content": [
                {"component": "VCol", "props": {"cols": 12, "sm": 6, "md": 3},
                 "content": [_stat(len(no_seed), "孤儿源文件",
                                   f"处置：{action_text.get(str(self._no_seed_action), self._no_seed_action)}",
                                   "mdi-file-hidden", warn if no_seed else ok)]},
                {"component": "VCol", "props": {"cols": 12, "sm": 6, "md": 3},
                 "content": [_stat(len(invalid), "无效做种",
                                   f"处置：{action_text.get(str(self._invalid_action), self._invalid_action)}",
                                   "mdi-alert-circle-outline", warn if invalid else ok)]},
                {"component": "VCol", "props": {"cols": 12, "sm": 6, "md": 3},
                 "content": [_stat(len(red), "个别红种",
                                   f"处置：{action_text.get(str(self._red_action), self._red_action)}",
                                   "mdi-record-circle-outline", warn if red else ok)]},
                {"component": "VCol", "props": {"cols": 12, "sm": 6, "md": 3},
                 "content": [_stat(len(unavailable), "下载器异常",
                                   "本轮已跳过，未做任何处置", "mdi-lan-disconnect",
                                   warn if unavailable else ok)]},
            ],
        })

        # ③ 明细卡片
        no_seed_rows = [{
            "component": "tr",
            "content": [
                {"component": "td", "props": {"class": "text-body-2"},
                 "text": item.get("path", "") or "-"},
                {"component": "td", "content": [{
                    "component": "VChip",
                    "props": {"size": "x-small", "variant": "tonal", "color": "warning"},
                    "text": f"已持续 {item.get('days', 1)} 次",
                }]},
            ],
        } for item in no_seed[:max_rows] if isinstance(item, dict)]
        page.append(_card(
            "孤儿源文件（本地存在但一直无下载器做种）", "mdi-file-hidden", warn,
            f"{len(no_seed)} 项", "warning",
            [_scroll_table(["文件路径", "已持续"], no_seed_rows, min_width=680)
             if no_seed_rows else _empty_alert("未发现孤儿源文件。")],
        ))

        def _seed_rows(items: List[dict], color_name: str) -> List[dict]:
            out = []
            for item in items[:max_rows]:
                if not isinstance(item, dict):
                    continue
                out.append({
                    "component": "tr",
                    "content": [
                        {"component": "td", "content": [{
                            "component": "VChip",
                            "props": {"size": "x-small", "variant": "tonal", "color": color_name},
                            "text": item.get("dl", "") or "-",
                        }]},
                        {"component": "td", "props": {"class": "text-body-2"},
                         "text": item.get("name", "") or "-"},
                        {"component": "td", "props": {"class": "text-body-2"},
                         "text": f"{item.get('days', 1)} 次"},
                    ],
                })
            return out

        invalid_rows = _seed_rows(invalid, "error")
        page.append(_card(
            "无效做种（任务仍在但文件丢失或报错）", "mdi-alert-circle-outline", warn,
            f"{len(invalid)} 项", "warning",
            [_scroll_table(["下载器", "种子", "已持续"], invalid_rows, min_width=760)
             if invalid_rows else _empty_alert("未发现无效做种任务。")],
        ))

        red_rows = _seed_rows(red, "purple")
        page.append(_card(
            "个别红种（tracker 全部失败，整站未失联，不看失败原因）", "mdi-record-circle-outline", purple,
            f"{len(red)} 项", "warning",
            [_scroll_table(["下载器", "种子", "已持续"], red_rows, min_width=760)
             if red_rows
             else _empty_alert("未发现个别红种任务。")]
            + ([{"component": "div",
                 "props": {"class": "text-caption text-medium-emphasis mt-2"},
                 "text": f"单下载器红种占做种数 80% 以上时只通知不处置；"
                         f"表格最多显示前 {max_rows} 项。"}]
               if len(red) > max_rows else []),
        ))

        # 整站红种：按站点聚合展示，不再逐条列出具体种子。
        # site_offline 是全部跟踪中的站点（含未达提醒天数的），red_exempt 是当前被豁免的种子明细，
        # 两者同源；用 red_exempt 按 host 补出「涉及下载器」。
        _site_offline_hosts = {str(item.get("host", "")) for item in site_offline
                               if isinstance(item, dict) and item.get("host")}
        if _site_offline_hosts or red_exempt:
            try:
                from app.db.oper.site import SiteOper
                _sites = SiteOper().list() or []
            except Exception:
                _sites = []

            def _site_disp(host: str) -> Tuple[str, str]:
                """tracker 域名匹配站点，返回（站点名, 站点域名）；匹配不上时两者都显示该域名。"""
                h = (host or "").lower()
                best_label, best_site = "", None
                for _s in _sites:
                    _d = (getattr(_s, "domain", "") or "").lower()
                    for _label in _d.split("."):
                        if len(_label) >= 4 and _label in h and len(_label) > len(best_label):
                            best_label, best_site = _label, _s
                if best_site is not None:
                    return (getattr(best_site, "name", "") or best_label,
                            getattr(best_site, "domain", "") or h)
                return h or "-", h or "-"

            # 按 host 聚合 red_exempt：涉及下载器集合 + 豁免种子数
            _exempt_by_host: Dict[str, Dict[str, Any]] = {}
            for item in red_exempt:
                if not isinstance(item, dict):
                    continue
                host = str(item.get("host", "") or "")
                if not host:
                    continue
                bucket = _exempt_by_host.setdefault(
                    host, {"dls": set(), "count": 0})
                dl = str(item.get("dl", "") or "")
                if dl:
                    bucket["dls"].add(dl)
                bucket["count"] += 1

            # 站点清单：以跟踪表为准；跟踪表没有、但当前有豁免种子的站点也纳入
            merged_sites: Dict[str, Dict[str, Any]] = {}
            for item in site_offline:
                if isinstance(item, dict) and item.get("host"):
                    merged_sites[str(item["host"])] = {
                        "host": str(item["host"]),
                        "days": item.get("days", 0),
                        "failed": item.get("failed", 0),
                    }
            for host, agg in _exempt_by_host.items():
                if host not in merged_sites:
                    merged_sites[host] = {
                        "host": host,
                        "days": 0,
                        "failed": agg["count"],
                    }

            def _site_status(days: Any) -> Tuple[str, str]:
                """按连续失联天数返回（状态文字, chip 颜色）。"""
                try:
                    value = float(days or 0)
                except (TypeError, ValueError):
                    value = 0.0
                if self._site_offline_delete and self._site_offline_delete_days > 0:
                    if value >= self._site_offline_delete_days:
                        return (f"满 {self._site_offline_delete_days} 天，将删除", "error")
                    return (f"跟踪中·满 {self._site_offline_delete_days} 天删除", "warning")
                if self._site_offline_alert_days and value >= self._site_offline_alert_days:
                    return ("跟踪中·每 7 天提醒", "warning")
                return ("观察中", "info")

            offline_rows = []
            for item in sorted(merged_sites.values(),
                               key=lambda x: -float(x.get("days") or 0))[:max_rows]:
                host = str(item.get("host", ""))
                agg = _exempt_by_host.get(host) or {}
                status_text, status_color = _site_status(item.get("days"))
                offline_rows.append({
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-body-2"},
                         "content": [
                             {"component": "VChip",
                              "props": {"size": "x-small", "variant": "tonal",
                                        "color": "warning", "class": "mr-1"},
                              "text": _site_disp(host)[0]},
                             {"component": "VChip",
                              "props": {"size": "x-small", "variant": "outlined",
                                        "color": "grey"},
                              "text": _site_disp(host)[1]},
                         ]},
                        {"component": "td", "props": {"class": "text-caption"},
                         "text": ("、".join(sorted(agg.get("dls") or [])) or "-")},
                        {"component": "td", "props": {"class": "text-caption"},
                         "text": str(item.get("failed", 0))},
                        {"component": "td", "props": {"class": "text-caption"},
                         "text": f"{item.get('days', 0)} 天"},
                        {"component": "td", "content": [{
                            "component": "VChip",
                            "props": {"size": "x-small", "variant": "tonal",
                                      "color": status_color},
                            "text": status_text,
                        }]},
                    ],
                })
            _offline_hint = (
                "判定依据：该站做种任务 ≥90% 连不上，且直接访问站点域名同样不可达（两级都成立才计入）。"
            )
            if self._site_offline_delete and self._site_offline_delete_days > 0:
                _offline_hint += (f"已开启超期删除：连续失联满 {self._site_offline_delete_days} 天后，"
                                  "自动删除该站全部种子任务；源文件仍被其它正常种子覆盖则只删任务保留文件，"
                                  "无任何正常种子覆盖时连同源文件一起删除。")
            else:
                _offline_hint += (f"当前不处置：连续失联达到 {self._site_offline_alert_days} 天后每 7 天提醒一次；"
                                  "确认站点已废弃可自行清理对应种子，或开启「整站失联超期删除」。")
            page.append(_card(
                ("整站红种（站点失联，按站点展示）"
                 + (f"·满 {self._site_offline_delete_days} 天自动删除"
                    if self._site_offline_delete and self._site_offline_delete_days > 0
                    else "·不按个别红种处置")),
                "mdi-lan-disconnect", warn, f"{len(merged_sites)} 个站", "warning",
                [_scroll_table(["站点", "涉及下载器", "失联种子数", "连续失联", "状态"],
                               offline_rows, min_width=860)]
                + [{"component": "div",
                    "props": {"class": "text-caption text-medium-emphasis mt-2"},
                    "text": _offline_hint}],
            ))

        unavail_rows = [{
            "component": "tr",
            "content": [
                {"component": "td", "props": {"class": "text-body-2"},
                 "text": item.get("name", "") or "-"},
                {"component": "td", "props": {"class": "text-caption"},
                 "text": str(item.get("err", ""))[:160] or "-"},
            ],
        } for item in unavailable[:max_rows] if isinstance(item, dict)]
        page.append(_card(
            "下载器异常（本轮已跳过，未做任何处置）", "mdi-lan-disconnect", info_c,
            f"{len(unavailable)} 项", "info",
            [_scroll_table(["下载器", "错误"], unavail_rows, min_width=680)
             if unavail_rows else _empty_alert("全部下载器在线。")],
        ))

        # ④ 最近处置记录
        handled_rows = [{
            "component": "tr",
            "content": [
                {"component": "td", "props": {"class": "text-caption"},
                 "text": item.get("time", "") or "-"},
                {"component": "td", "props": {"class": "text-body-2"},
                 "text": item.get("text", "") or "-"},
            ],
        } for item in handled[-20:] if isinstance(item, dict)]
        page.append(_card(
            "最近处置记录", "mdi-history", ok, f"{len(handled)} 条", "success",
            [_scroll_table(["时间", "内容"], list(reversed(handled_rows)), min_width=680)
             if handled_rows else _empty_alert("暂无处置记录。")],
        ))

        # ⑤ 口径说明
        page.append(_footer([
            "判定口径与安全边界",
            "· 下载器连接失败或取任务报错 → 该下载器本轮跳过，绝不判孤儿；全部不可用 → 整轮中止。",
            f"· 天数按实际扫描轮次累计（消失即清零），连续 {self._days} 次仍存在才按配置处置。",
            "· 个别红种＝该任务 tracker 全部失败（不看原因）；整站红种＝两级失联判定；单下载器红种占比 ≥80% 时只通知不处置。",
            "· 删除类处置需显式开启「允许删除」，未开启时只通知；表格每类最多显示前 200 项。",
        ]))

        return page


    def get_service(self) -> List[Dict[str, Any]]:
        """注册定时检测服务。"""
        if self._enabled and self._cron:
            return [
                {
                    "id": "SeedSourceGuard",
                    "name": "做种守卫检测",
                    "trigger": CronTrigger.from_crontab(self._cron),
                    "func": self._run_scheduled,
                },
                {
                    "id": "SeedSourceGuardAutofix",
                    "name": "非全补全",
                    "trigger": CronTrigger.from_crontab("*/15 * * * *"),
                    "func": self._run_autofix,
                }
            ]
        return []

    def stop_service(self) -> None:
        """停止插件后台服务并释放资源（定时任务由 MoviePilot 框架统一管理）。"""
        return None

    def _run_scheduled(self) -> None:
        """定时任务入口：按配置执行检测与处置（等价于命令行的 run）。

        处置开关必须由本入口显式给出，不能写成服务字典的额外参数：
        MoviePilot v3 的服务约定里 `kwargs` 属定时器参数（交给触发器，
        CronTrigger 实例会静默忽略），传给插件方法的参数键是 `func_kwargs`；
        写错键名不会报错，只会让 handle 一直落到默认值 False，
        定时任务便永远停留在「仅检测」而从不执行已配置的删除/移动。
        """
        self._run_check(handle=True)

    def _run_autofix(self) -> None:
        """非全补全定时入口：把带非全标签任务的跳过文件恢复为普通下载。

        与红种检测完全解耦（独立防重入锁与独立定时），只调整文件优先级，
        不触碰删除/移动等处置逻辑；补全完成后由下载器助手按
        「选定大小 ≥ 总大小」自动摘除非全标签，随后转移做种才会接手。
        """
        if not self._enabled or not self._autofix_enabled:
            return
        if getattr(self, "_autofix_running", False):
            logger.debug("非全补全上一轮仍在执行，本轮跳过（防重入）")
            return
        self._autofix_running = True
        try:
            self._autofix_inner()
        except Exception as err:
            logger.error(f"非全补全执行失败：{err}", exc_info=True)
        finally:
            self._autofix_running = False

    def _autofix_inner(self) -> None:
        """扫描参与下载器中带非全标签的任务，把 priority=0 的文件恢复下载。

        仅处理提供 set_files 能力的下载器（qBittorrent）；文件清单中
        priority 小于等于 0 的即被跳过的文件，恢复为 1 后下载器继续补齐。
        """
        if not self._autofix_tag:
            return
        try:
            helper = self._get_helper()
        except Exception as err:
            logger.warning(f"非全补全：下载器助手不可用，本轮跳过：{err}")
            return
        services = helper.get_services(name_filters=self._downloaders or None)
        if not services:
            return
        fixed_count = 0
        file_count = 0
        fixed_names: List[str] = []
        for name, service in services.items():
            instance = getattr(service, "instance", None)
            if instance is None or not hasattr(instance, "set_files"):
                continue
            try:
                if hasattr(instance, "is_inactive") and instance.is_inactive():
                    continue
                torrents, error = instance.get_torrents()
            except Exception as err:
                logger.debug(f"非全补全：读取下载器 {name} 任务失败：{err}")
                continue
            if error or not torrents:
                continue
            for torrent in torrents or []:
                try:
                    raw_tags = torrent.get("tags") or torrent.get("labels") or []
                    if isinstance(raw_tags, (list, tuple)):
                        tags = {str(tag).strip() for tag in raw_tags}
                    else:
                        tags = {tag.strip() for tag in str(raw_tags).split(",") if tag.strip()}
                    if self._autofix_tag not in tags:
                        continue
                    hash_value = str(torrent.get("hash") or torrent.get("hashString") or "")
                    if not hash_value:
                        continue
                    files = instance.get_files(hash_value)
                    if not files:
                        continue
                    skip_ids = [
                        f.get("id") for f in files
                        if isinstance(f, dict) and f.get("id") is not None
                        and int(f.get("priority") or 0) <= 0
                    ]
                    if not skip_ids:
                        continue
                    if instance.set_files(torrent_hash=hash_value, file_ids=skip_ids, priority=1):
                        fixed_count += 1
                        file_count += len(skip_ids)
                        fixed_names.append(str(torrent.get("name") or hash_value)[:80])
                        logger.info(
                            f"非全补全：[{name}] {torrent.get('name')} "
                            f"已恢复 {len(skip_ids)} 个跳过文件")
                except Exception as err:
                    logger.debug(f"非全补全：处理任务失败（{name}）：{err}")
                    continue
        if fixed_count and self._notify:
            lines = "\n".join(f"  - {item}" for item in fixed_names[:5])
            if fixed_count > 5:
                lines += f"\n  - 等共 {fixed_count} 个任务，请到下载器查看"
            self.post_message(
                title="做种守卫 · 非全补全",
                text=(f"已恢复 {fixed_count} 个任务的跳过文件（共 {file_count} 个文件）：\n{lines}\n"
                      "全部下载完成后，「非全」标签将由下载器助手自动摘除。"),
                mtype=NotificationType.SiteMessage,
            )

    # ── 调度与命令 ────────────────────────────────────────────

    @eventmanager.register(EventType.PluginAction)
    def handle_command(self, event: Event = None) -> None:
        """处理远程命令事件。"""
        if not event or not event.event_data:
            return
        action = event.event_data.get("action")
        if action not in ("check", "run"):
            return
        self.post_message(
            channel=event.event_data.get("channel"),
            title="做种守卫",
            text="开始执行检测...",
            userid=event.event_data.get("user"),
        )
        # 「立即检测」只看不计数：手动查看不应消耗「连续 N 天」的阈值；
        # 「立即检测并处置」等同一次真实轮次，照常计数
        is_run = action == "run"
        self._run_check(handle=is_run, count=is_run)

    # ── 核心检测 ──────────────────────────────────────────────

    def _run_check(self, handle: bool = False, count: bool = True) -> None:
        """检测入口：加非重入保护后执行实际检测。

        定时任务与聊天命令可能并发触发两轮检测，并发会竞争 days 计数
        （读改写覆盖）并对同一任务重复删除，故同一时刻只允许一轮在跑。

        :param handle: 是否按配置执行处置动作
        :param count: 是否推进轮次计数。手动「仅检测」传 False——
            手动查看的本意是了解当前状况，不该影响自动处置节奏，
            否则频繁手动查看会让「连续 N 天」的阈值被提前耗尽
        """
        if getattr(self, "_running", False):
            logger.warning("做种守卫上一轮检测仍在执行中，本轮跳过（防重入）")
            return
        self._running = True
        try:
            self._run_check_inner(handle=handle, count=count)
        finally:
            self._running = False

    def _run_check_inner(self, handle: bool = False, count: bool = True) -> None:
        """执行一轮完整检测，handle=True 时按配置处置达标项。"""
        if not self._enabled:
            logger.warning("做种守卫未启用，跳过本轮检测")
            return
        # 状态容器
        report = {
            "no_seed": [],     # [{path}]
            "invalid": [],     # [{dl, name, hash}]
            "unavailable": [],  # [{name, err}]
        }
        task_index = {}   # 下载器名 -> 任务列表 [{hash,name,root,state,complete}]
        # 不支持类型下载器的任务仅用于孤儿覆盖保护，不参与任何检测与处置
        unsupported_index: Dict[str, list] = {}
        try:
            self._downloader_helper = self._get_helper()
        except Exception as err:
            logger.error(f"初始化下载器助手失败：{err}")
            self._notify_unavailable("下载器助手初始化失败", str(err), handle=handle)
            return

        services = self._downloader_helper.get_services(name_filters=self._downloaders or None)
        if not services:
            # 配置的检测范围一个都没匹配上（下载器改名/停用/删除）会让插件静默停摆，
            # 必须落盘并通知，否则只能靠翻日志才发现
            logger.warning("未获取到任何已配置的下载器，本轮跳过")
            self._save_report(
                {"unavailable": [{"name": "-", "err": "未匹配到任何已配置的下载器"}]},
                last_run="未匹配到下载器，本轮已跳过")
            self._notify_unavailable(
                "下载器匹配为空",
                "「参与检测的下载器」未匹配到任何已配置下载器，请核对配置中的名称"
                "与「系统设置 - 下载器」是否一致；留空表示检测全部。",
                handle=handle)
            return

        # 1. 逐下载器获取任务
        for name, service in services.items():
            instance = getattr(service, "instance", None)
            if instance is None:
                report["unavailable"].append({"name": name, "err": "无下载器实例"})
                continue
            try:
                if hasattr(instance, "is_inactive") and instance.is_inactive():
                    report["unavailable"].append({"name": name, "err": "下载器未连接"})
                    continue
                torrents, error = instance.get_torrents()
            except Exception as err:
                logger.error(f"下载器 {name} 获取任务失败：{err}")
                report["unavailable"].append({"name": name, "err": str(err)[:200]})
                continue
            if error:
                logger.error(f"下载器 {name} 获取任务返回错误：{error}")
                report["unavailable"].append({"name": name, "err": str(error)[:200]})
                continue
            normalized = self._normalize_torrents(name, torrents or [])
            # 拉黑不支持的下载器类型：红种判定依赖 tracker 状态数据源，
            # qB/Transmission 之外拿不到该数据，检测结果不可靠，整机跳过；
            # 但其任务路径仍纳入孤儿覆盖保护，避免其管理的文件被误判孤儿删除
            provider = self._provider_kind(instance)
            if provider not in ("qb", "tr"):
                logger.warning(
                    f"下载器 {name} 类型（{provider}）不支持红种/无效判定，已拉黑跳过检测"
                    "（其任务路径仍纳入孤儿覆盖保护，不会被误判孤儿）")
                if normalized:
                    unsupported_index[name] = normalized
                report["unavailable"].append(
                    {"name": name, "err": f"不支持的下载器类型（{provider}），已跳过检测"})
                continue
            task_index[name] = normalized
            logger.info(f"下载器 {name}：任务 {len(normalized)} 个")

        # 2. 若所选下载器全部不可用：直接中止，绝不做任何处置
        if not task_index:
            logger.error("所有下载器均不可用，本轮检测中止，不进行任何处置")
            self._save_report(report, last_run="全部下载器不可用，已中止")
            self._notify_summary(report, handled=handle)
            return

        # 3. 无效做种检测（单类检测异常只记入异常清单，不中断整轮：
        #    三类检测相互独立，一类出错不该让另外两类的结果也丢失）
        try:
            report["invalid"] = self._detect_invalid(task_index)
        except Exception as err:
            logger.error(f"无效做种检测异常，本轮跳过该类检测：{err}")
            report["unavailable"].append({"name": "无效做种检测", "err": str(err)[:200]})

        # 3b. 红种做种检测（tracker 全部通告失败）
        host_stats: Dict[str, Dict[str, int]] = {}
        try:
            red_candidates, hold_count, host_stats = self._detect_red(task_index, services)
            report["red"] = red_candidates
            report["hold_count"] = hold_count
            report["host_stats"] = host_stats
        except Exception as err:
            logger.error(f"红种检测异常，本轮跳过该类检测：{err}")
            report["unavailable"].append({"name": "红种检测", "err": str(err)[:200]})

        # 4. 孤儿源文件检测
        try:
            report["no_seed"] = self._detect_no_seed(task_index, extra_roots=[
                str(t["root"]) for tasks in unsupported_index.values()
                for t in tasks if t.get("root")
            ])
        except Exception as err:
            logger.error(f"孤儿源文件检测异常，本轮跳过该类检测：{err}")
            report["unavailable"].append({"name": "孤儿源文件检测", "err": str(err)[:200]})

        # 5. 按天计数并处置
        handled_list = self._settle(report, handle=handle, task_index=task_index,
                                    host_stats=host_stats, services=services,
                                    unsupported_index=unsupported_index, count=count)

        # 6. 落盘与通知
        self._save_report(report, handled_list=handled_list)
        self._notify_summary(report, handled=handle, handled_list=handled_list)

    # ── 数据获取工具 ──────────────────────────────────────────

    @staticmethod
    def _get_helper():
        """构造 MoviePilot 下载器助手实例。"""
        from app.helper.downloader import DownloaderHelper
        return DownloaderHelper()

    @staticmethod
    def _split_lines(value: Optional[str]) -> List[str]:
        """按行拆分配置文本，忽略空行。"""
        if not value:
            return []
        return [line.strip() for line in str(value).splitlines() if line.strip()]

    @staticmethod
    def _split_comma(value: Optional[str]) -> List[str]:
        """按逗号拆分配置文本，忽略空项。"""
        if not value:
            return []
        return [item.strip() for item in str(value).split(",") if item.strip()]

    @staticmethod
    def _tget(torrent: Any, *keys: str, default: Any = None) -> Any:
        """兼容 dict 与对象的属性读取，按别名链逐个尝试。"""
        for key in keys:
            try:
                if isinstance(torrent, dict):
                    if key in torrent and torrent.get(key) not in (None, ""):
                        return torrent.get(key)
                else:
                    value = getattr(torrent, key, None)
                    if value is not None and value != "":
                        return value
            except Exception:
                continue
        return default

    def _normalize_torrents(self, dl_name: str, torrents: list) -> List[Dict[str, Any]]:
        """将下载器原始任务对象规范化为内部结构。"""
        result = []
        for torrent in torrents or []:
            try:
                state = str(self._tget(
                    torrent, "state", "status", "torrent_status", default=""
                )).lower()
                name = str(self._tget(torrent, "name", "torrent_name", default="") or "")
                hash_value = str(self._tget(
                    torrent, "hash", "hashString", "id", default=""
                ) or "")
                progress = self._tget(torrent, "progress", "percent_done", default=0) or 0
                root, save_path = self._task_paths(torrent, dl_name)
                if not root or not name:
                    continue
                result.append({
                    "dl": dl_name,
                    "hash": hash_value,
                    "name": name,
                    "state": state,
                    "progress": float(progress or 0),
                    "root": root,
                    "save_path": save_path,
                    # Transmission 的 get_torrents 已附带 trackerStats，供红种判定；qb/rTorrent 为空
                    "tracker_stats": self._tget(
                        torrent, "trackerStats", "tracker_stats", default=None
                    ),
                })
            except Exception as err:
                logger.debug(f"解析下载器 {dl_name} 任务失败：{err}")
                continue
        return result

    def _task_paths(self, torrent: Any, dl_name: str) -> Tuple[str, str]:
        """提取任务内容根路径与保存目录，兼容 qB/TR/rTorrent 等客户端。

        :return: (root, save_path)；qB 的 root 为 content_path（精确到文件或目录），
            TR/rTorrent 无 content_path 时 root 退回任务目录；save_path 用于把
            下载器返回的相对文件名拼成绝对路径。
        """
        try:
            # qBittorrent：content_path 已含文件或目录
            content_path = self._tget(
                torrent, "content_path", "contentPath", default=""
            )
            save_path = str(self._tget(
                torrent, "save_path", "savePath", "downloadDir",
                "download_dir", "directory", default="") or "").rstrip("/")
            name = self._tget(torrent, "name", "torrent_name", default="")
            if content_path:
                return str(content_path).rstrip("/"), save_path
            # 保存目录 + 名称
            if save_path:
                return save_path, save_path
            if name:
                logger.debug(f"下载器 {dl_name} 任务 {name} 无保存路径信息")
        except Exception as err:
            logger.debug(f"提取任务路径失败：{err}")
        return "", ""

    # ── 异常判定 ──────────────────────────────────────────────

    def _detect_invalid(self, task_index: Dict[str, list]) -> List[Dict[str, Any]]:
        """检测无效做种任务：应做种但文件丢失或任务报错。"""
        invalid = []
        for dl_name, tasks in task_index.items():
            for task in tasks:
                state = task["state"]
                if state in self._IGNORE_STATES:
                    continue
                root = task["root"]
                # 根路径为空的任务在 _normalize_torrents 已被过滤，此处只需判报错状态
                broken_state = state in self._INVALID_STATES
                # 路径不存在或目录为空
                file_broken = False
                if root:
                    file_broken = not self._path_ok(root)
                if broken_state or file_broken:
                    invalid.append({
                        "dl": dl_name,
                        "hash": task["hash"],
                        "name": task["name"],
                        "root": root,
                        "state": state,
                    })
        return invalid

    def _detect_red(self, task_index: Dict[str, list],
                    services: Optional[dict] = None
                    ) -> Tuple[List[Dict[str, Any]], Dict[str, int], Dict[str, Dict[str, int]]]:
        """检测红种做种任务：处于做种状态但 tracker 全部通告失败。

        返回 (红种明细列表, 各下载器做种候选数, 各站点任务统计)。每个明细项带 kind：
        unreachable=连不上站点（含换域名、维护、DNS/证书问题）；dead=站点明确回
        「无此种子」；unknown=站点有应答但原因不明（如 403/405）。除 unreachable
        之外全部按红种处置。站点统计按 tracker 域名聚合该站任务总数与「连不上」任务数，
        供整站失联判定使用。
        qBittorrent 需逐任务查询 tracker 状态，候选超过上限时跳过；
        Transmission 直接使用任务自带的 trackerStats，无额外请求开销。
        """
        red: List[Dict[str, Any]] = []
        hold_count: Dict[str, int] = {}
        host_stats: Dict[str, Dict[str, int]] = {}

        def _record_hosts(tracker_stats: Any, failed: bool) -> None:
            """累计每个 tracker 域名的任务总数与「连不上」任务数。"""
            for host in self._tracker_hosts(tracker_stats):
                stat = host_stats.setdefault(host, {"total": 0, "failed": 0})
                stat["total"] += 1
                if failed:
                    stat["failed"] += 1

        for dl_name, tasks in task_index.items():
            candidates = [t for t in tasks if self._is_hold_state(t["state"])]
            hold_count[dl_name] = len(candidates)
            if not candidates:
                continue
            instance = None
            if services:
                instance = getattr(services.get(dl_name), "instance", None)
            provider = self._provider_kind(instance)
            if provider == "qb":
                if len(candidates) > self._QB_TRACKER_QUERY_LIMIT:
                    logger.warning(
                        f"下载器 {dl_name} 做种任务 {len(candidates)} 个超过红种检测上限，本轮跳过红种检测"
                    )
                    continue
                qbc = getattr(instance, "qbc", None)
                if qbc is None:
                    continue
                for task in candidates:
                    hash_value = task.get("hash", "")
                    if not hash_value:
                        continue
                    try:
                        trackers = qbc.torrents_trackers(torrent_hash=hash_value) or []
                    except Exception as err:
                        # 单任务查询失败不影响其余任务的红种检测
                        logger.debug(f"下载器 {dl_name} 查询 tracker 状态失败 {hash_value}：{err}")
                        continue
                    verdict = self._torrent_red(task, trackers)
                    # 只有「连不上」计入站点失联统计：dead / 403 等说明站点仍在应答
                    _record_hosts(trackers, bool(verdict) and verdict[0] == "unreachable")
                    if verdict:
                        red.append(self._red_item(task, dl_name, verdict[0], verdict[1],
                                                  self._primary_host(trackers)))
                continue
            # Transmission / 其它：优先使用任务自带 trackerStats
            for task in candidates:
                tracker_stats = task.get("tracker_stats")
                verdict = self._torrent_red(task, tracker_stats)
                _record_hosts(tracker_stats, bool(verdict) and verdict[0] == "unreachable")
                if verdict:
                    red.append(self._red_item(task, dl_name, verdict[0], verdict[1],
                                              self._primary_host(tracker_stats)))
        return red, hold_count, host_stats

    @staticmethod
    def _provider_kind(instance: Any) -> str:
        """判断下载器实例类型（qb/tr/其它）。"""
        if instance is None:
            return "unknown"
        try:
            if getattr(instance, "qbc", None) is not None:
                return "qb"
            if getattr(instance, "trc", None) is not None:
                return "tr"
        except Exception:
            return "unknown"
        return "unknown"

    @staticmethod
    def _red_item(task: Dict[str, Any], dl_name: str,
                  kind: str = "", reason: str = "", host: str = "") -> Dict[str, Any]:
        """构造红种明细项，附带失败归类 kind、原始失败原因 reason 与 tracker 域名 host。"""
        return {
            "dl": dl_name,
            "hash": task.get("hash", ""),
            "name": task.get("name", ""),
            "root": task.get("root", ""),
            "save_path": task.get("save_path", ""),
            "state": task.get("state", ""),
            "kind": kind,
            "reason": reason,
            "host": host,
        }

    @staticmethod
    def _tracker_hosts(tracker_stats: Any) -> List[str]:
        """提取真实 tracker 域名列表（排除 DHT/PeX/LSD 等内置项），全部小写去重。"""
        hosts: List[str] = []
        for item in (tracker_stats or []):
            if not item:
                continue
            if isinstance(item, dict):
                url = str(item.get("url") or item.get("host") or "")
            else:
                url = str(getattr(item, "url", "") or getattr(item, "host", ""))
            if not url or url.startswith("**"):
                continue
            # 去掉协议与端口，形如 https://tracker.xxx.com:443/announce -> tracker.xxx.com
            rest = url.split("://", 1)[-1]
            host = rest.split("/", 1)[0].split(":", 1)[0].strip().lower()
            if host and host not in hosts:
                hosts.append(host)
        return hosts

    def _primary_host(self, tracker_stats: Any) -> str:
        """取该任务的主 tracker 域名，用于把红种项归到具体站点。"""
        hosts = self._tracker_hosts(tracker_stats)
        return hosts[0] if hosts else ""

    def _torrent_red(self, task: Dict[str, Any],
                     tracker_stats: Any) -> Optional[Tuple[str, str]]:
        """判定单个任务的红种类型：做种状态、文件完好且 tracker 全部失败。

        非红种返回 None；红种返回 (kind, 失败原因摘要)。
        """
        state = task.get("state", "")
        if state in self._INVALID_STATES or not self._is_hold_state(state):
            return None
        if not self._path_ok(task.get("root", "")):
            # 文件丢失/目录为空归无效做种处理，不在红种路径重复计数
            return None
        return self._tracker_red_verdict(tracker_stats)

    @staticmethod
    def _classify_tracker_failure(text: str) -> str:
        """按通告失败原因归类：dead / unreachable / unknown。"""
        low = str(text or "").lower()
        if any(hint in low for hint in SeedSourceGuard._DEAD_HINTS):
            return "dead"
        if any(hint in low for hint in SeedSourceGuard._UNREACHABLE_HINTS):
            return "unreachable"
        return "unknown"

    @staticmethod
    def _to_int(value: Any, default: int = 0) -> int:
        """安全转整数：客户端返回非数字时回退默认值，不中断整轮检测。"""
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _to_float(value: Any, default: float = 0.0) -> float:
        """安全转浮点：历史数据格式异常时回退默认值，不中断处置链路。"""
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _tracker_red_verdict(tracker_stats: Any) -> Optional[Tuple[str, str]]:
        """解析 tracker 数据，返回红种归类与失败原因；非红种返回 None。

        判定顺序：只要有任一真实 tracker 通告成功就不算红种；全部失败时，
        只要有一个 tracker 明确回「无此种子」即判 dead（站点还能应答，说明是
        种子在站上没了）；否则，若全部失败都是连接类故障即判 unreachable
        （站点失联/换域名），其余情况判 unknown。
        兼容 qBittorrent 的 torrents_trackers（status 字段）与 Transmission 的
        trackerStats（lastAnnounceSucceeded / lastAnnounceTime 字段）。
        """
        stats = tracker_stats or []
        real = []
        for item in stats:
            if not item:
                continue
            if isinstance(item, dict):
                url = str(item.get("url") or item.get("host") or "")
            else:
                url = str(getattr(item, "url", "") or getattr(item, "host", ""))
            if url.startswith("**"):  # DHT / PeX / LSD 等内置 tracker 不计
                continue
            real.append(item)
        if not real:
            return None

        def fget(it: Any, key: str, default: Any = None) -> Any:
            """兼容 dict 与对象的字段读取，并同时兼容 camelCase / snake_case 字段名。

            Transmission 的 trackerStats 经 transmission-rpc 封装后暴露
            last_announce_succeeded 等 snake_case 属性，而原始 RPC 字段为
            lastAnnounceSucceeded，因此按 camelCase 名读取不到真实值时自动
            再尝试其 snake_case 形式。
            """
            candidates = [key]
            snake = "".join("_" + ch.lower() if ch.isupper() else ch for ch in key)
            if snake != key:
                candidates.append(snake)
            for name in candidates:
                try:
                    value = it.get(name) if isinstance(it, dict) else getattr(it, name, None)
                except Exception:
                    continue
                if value is not None:
                    return value
            return default
        announced = False
        succeeded = False
        kinds: List[str] = []
        reasons: List[str] = []
        for it in real:
            if fget(it, "status") is not None:  # qBittorrent tracker 状态
                status = SeedSourceGuard._to_int(fget(it, "status"))
                if status in (2, 3):  # WORKING / UPDATING：至少一个正常则不红
                    return None
                # 4=NOT_WORKING、5=TRACKER_ERROR、6=UNREACHABLE 均为明确通告失败；
                # 0=DISABLED（用户禁用）与 1=NOT_CONTACTED（从未联系）不计入，
                # 后者对应「从未通告不判红」的保守口径。
                # qB 状态枚举见 qbittorrentapi.TrackerStatus（对应 qB trackerentrystatus.h）
                if status in (4, 5, 6):
                    announced = True
                    message = str(fget(it, "msg") or fget(it, "message") or "")
                    if not message:
                        message = {4: "tracker not working", 5: "tracker error",
                                   6: "tracker unreachable"}.get(status, "")
                    reasons.append(message)
                    # 6=UNREACHABLE 语义明确，直接归「连不上」；4/5 按文案归类
                    if status == 6:
                        kinds.append("unreachable")
                    else:
                        kinds.append(SeedSourceGuard._classify_tracker_failure(message))
                continue
            # Transmission trackerStats
            succ = fget(it, "lastAnnounceSucceeded")
            atime = SeedSourceGuard._to_int(fget(it, "lastAnnounceTime"))
            result = str(fget(it, "lastAnnounceResult") or "")
            if atime > 0:
                announced = True
            if succ:
                succeeded = True
            if result and "Success" in result:
                succeeded = True
            if atime > 0 and not succ:
                reasons.append(result)
                kinds.append(SeedSourceGuard._classify_tracker_failure(result))
        if succeeded or not announced:
            return None
        if not kinds:
            return "unknown", ""
        if any(kind == "dead" for kind in kinds):
            return "dead", SeedSourceGuard._short_reason(reasons)
        if all(kind == "unreachable" for kind in kinds):
            return "unreachable", SeedSourceGuard._short_reason(reasons)
        return "unknown", SeedSourceGuard._short_reason(reasons)

    @staticmethod
    def _short_reason(reasons: List[str]) -> str:
        """把多条失败原因压缩为一条可读摘要（去重后取首条，最多 60 字）。"""
        for reason in reasons:
            text = str(reason or "").strip()
            if text:
                return text[:60]
        return ""

    @staticmethod
    def _is_hold_state(state: Any) -> bool:
        """判断任务是否处于应做种/保种的状态。

        兼容 qBittorrent 文本状态与 Transmission 的数字状态（seed=6、seed_wait=5）。
        """
        text = str(state or "").strip().lower()
        if text in SeedSourceGuard._HOLD_STATES:
            return True
        if text.isdigit() and int(text) in (5, 6):  # seed_wait / seed
            return True
        return False

    @staticmethod
    def _path_ok(root: str) -> bool:
        """判断任务根路径是否真实存在且非空。"""
        try:
            path = Path(root)
            if not path.exists():
                return False
            if path.is_dir():
                # 目录存在但没有任何内容也视为文件丢失
                try:
                    return any(path.iterdir())
                except OSError:
                    return False
            return path.is_file()
        except Exception:
            return False

    def _detect_no_seed(self, task_index: Dict[str, list],
                        extra_roots: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """检测孤儿源文件：扫描目录中存在但没有任何做种任务覆盖的目录。

        :param extra_roots: 不参与检测但需保护的路径（如已拉黑下载器的任务根），
            仅纳入覆盖保护，避免其管理的文件被误判孤儿删除
        """
        if not self._scan_dirs:
            logger.warning("未配置源文件扫描根目录，跳过孤儿文件检测")
            return []
        # 所有下载器任务根路径集合（含拉黑下载器，仅作覆盖保护）
        task_roots = []
        for tasks in task_index.values():
            for task in tasks:
                root = task["root"]
                if root:
                    task_roots.append(root)
        for root in extra_roots or []:
            if root:
                task_roots.append(str(root))
        # 建前缀树快速判断：任何任务根路径以 dir 为祖先即覆盖
        no_seed = []
        for scan_root in self._scan_dirs:
            base = Path(scan_root)
            if not base.is_dir():
                logger.warning(f"扫描根目录不存在：{scan_root}")
                continue
            self._walk_scan(base, 1, task_roots, no_seed)
        return no_seed

    def _walk_scan(self, directory: Path, depth: int, task_roots: List[str],
                   no_seed: List[Dict[str, Any]]) -> None:
        """递归探测目录树，找出未被任务覆盖的资源目录。"""
        if depth > self._max_depth:
            return
        try:
            entries = sorted(directory.iterdir())
        except OSError:
            return
        for entry in entries:
            if not entry.is_dir():
                continue
            # 隐藏目录与符号链接跳过
            if entry.name.startswith(".") or entry.is_symlink():
                continue
            if self._is_excluded(entry):
                continue
            path = str(entry)
            if self._covered(path, task_roots):
                # 该目录已被任务覆盖，其下视为有做种，不再下钻
                continue
            if depth < self._max_depth:
                # 未覆盖且还有深度：先看下层是否有任务覆盖（分类层级场景）
                try:
                    children = [c for c in entry.iterdir() if c.is_dir()]
                except OSError:
                    # 目录不可读（权限/已被并发删除）时按无子目录处理，不中断整轮
                    children = []
                if children:
                    self._walk_scan(entry, depth + 1, task_roots, no_seed)
                    continue
            # 叶子目录：仅当含实际文件时才视为孤儿源文件，纯空目录忽略
            if self._has_files(entry, depth):
                no_seed.append({"path": path})

    def _has_files(self, directory: Path, depth: int) -> bool:
        """判断目录内（至多到最大深度）是否包含实际文件。"""
        try:
            for item in directory.iterdir():
                if item.is_file():
                    return True
                if (item.is_dir() and not item.name.startswith(".")
                        and not item.is_symlink()
                        and depth < self._max_depth):
                    if self._has_files(item, depth + 1):
                        return True
        except OSError:
            return False
        return False

    def _is_excluded(self, entry: Path) -> bool:
        """判断目录是否命中排除关键词（大小写不敏感）。

        按配置文案「目录名或路径包含即跳过」实现：关键词既匹配目录名，
        也匹配完整路径片段，支持用路径段做更精确的排除。
        """
        if not self._exclude_keys:
            return False
        name = entry.name.lower()
        full = str(entry).lower()
        for key in self._exclude_keys:
            k = key.strip().lower()
            if k and (k in name or k in full):
                return True
        return False

    @staticmethod
    def _covered(path: str, task_roots: List[str]) -> bool:
        """判断目录是否被任一任务覆盖：任务根等于该目录、位于其下、
        或位于其上（任务内容无法排除包含该目录内的文件）均视为覆盖。

        任务根为目录祖先时必须算覆盖：例如任务内容根是整个分类目录，
        其下各资源目录的文件都属于该任务，若不判覆盖会被当成孤儿源文件
        按删除处置，误删正在做种的文件。代价是该任务根之上的残留无法
        被孤儿检测发现（保守方向，不误删）。
        """
        norm = path.rstrip("/")
        for root in task_roots:
            root_norm = root.rstrip("/")
            if (root_norm == norm
                    or root_norm.startswith(norm + "/")
                    or norm.startswith(root_norm + "/")):
                return True
        return False

    # ── 计数与处置 ────────────────────────────────────────────

    @staticmethod
    def _paths_overlap(a: str, b: str) -> bool:
        """判断两个路径是否有包含关系（相等或互为前缀目录）。"""
        a = (a or "").rstrip("/")
        b = (b or "").rstrip("/")
        if not a or not b:
            return False
        return a == b or a.startswith(b + "/") or b.startswith(a + "/")

    def _files_of(self, dl_name: str, task: Dict[str, Any],
                  files_cache: Optional[Dict[str, Optional[set]]] = None,
                  services: Optional[dict] = None) -> Optional[set]:
        """读取任务的绝对文件路径集合；不可得时返回 None。

        :param files_cache: 以任务 hash 为键的清单缓存，同一轮内复用，避免重复 RPC
        :param services: 已获取的下载器服务字典；缺省时按下载器名重新获取
        """
        hash_value = str(task.get("hash") or "")
        if not hash_value:
            return None
        cache = files_cache if files_cache is not None else {}
        # 缓存键必须含下载器名：同一 infohash 可同时存在于多个下载器
        # （qb 辅种 + tr 原种），只用 hash 会让两个任务的清单互相串号
        cache_key = f"{dl_name}:{hash_value}"
        if cache_key in cache:
            return cache[cache_key]
        result: Optional[set] = None
        try:
            if services is None:
                services = self._downloader_helper.get_services(name_filters=[dl_name])
            instance = getattr(services.get(dl_name), "instance", None) if services else None
            if instance is not None:
                files = instance.get_files(hash_value)
                if files is not None:
                    base = str(task.get("save_path") or task.get("root") or "").rstrip("/")
                    paths = set()
                    for f in files or []:
                        name = f.get("name") if isinstance(f, dict) else getattr(f, "name", None)
                        if not name:
                            continue
                        name = str(name).replace("\\", "/").rstrip("/")
                        if base and not name.startswith("/"):
                            name = f"{base}/{name.lstrip('/')}"
                        paths.add(name)
                    result = paths or None
        except Exception as err:
            logger.debug(f"读取任务文件清单失败 {dl_name} / {task.get('name', '')}：{err}")
        cache[cache_key] = result
        return result

    def _allow_remove_files(self, item: Dict[str, Any],
                            healthy_tasks: List[Dict[str, Any]],
                            services: Optional[dict] = None,
                            files_cache: Optional[Dict[str, Optional[set]]] = None
                            ) -> bool:
        """判定删除该任务时是否允许连同源文件一起删除。

        先按任务根路径等值快判（同路径任务必然共享文件）；不命中时做文件级交集
        验证：与该任务路径有重叠的正常任务逐一读取文件清单，任一交集非空即视为
        仍有其它辅种共享。文件清单不可得时保守视为仍有共享（只删任务保留文件），
        符合「安全第一，绝不误删」。
        :return: True=无共享可连文件删除；False=仍有共享只删任务。
        """
        root = str(item.get("root") or "").rstrip("/")
        if not root:
            return False
        candidates = [
            t for t in (healthy_tasks or [])
            if self._paths_overlap(root, str(t.get("root") or ""))
        ]
        if not candidates:
            return True
        my_files = self._files_of(item.get("dl", ""), item, files_cache, services)
        if not my_files:
            return False
        for cand in candidates:
            cand_files = self._files_of(cand.get("dl", ""), cand, files_cache, services)
            if cand_files is None:
                # 候选文件清单不可得：无法证明无共享，保守只删任务
                return False
            if my_files & cand_files:
                return False
        return True

    def _settle(self, report: Dict[str, Any], handle: bool,
                task_index: Optional[Dict[str, list]] = None,
                host_stats: Optional[Dict[str, Dict[str, int]]] = None,
                services: Optional[dict] = None,
                unsupported_index: Optional[Dict[str, list]] = None,
                count: bool = True
                ) -> List[Dict[str, Any]]:
        """按连续天数阈值推进记录，并执行达标项的处置动作。

        :param count: 是否推进轮次计数。手动「仅检测」传 False 时既不推进
            计数也不处置（stale 恒为空），只更新页面展示用的活跃清单，
            不影响自动处置的节奏。
        """
        days_data = self.get_data("days") or {}
        handled_list = []
        today = datetime.now().strftime("%Y-%m-%d")
        # 三个映射提前初始化：若 try 块中途异常，finally 之后生成活跃清单时
        # 仍能安全引用，不会因 NameError 把原始异常掩盖掉
        no_seed_map: Dict[str, Any] = {}
        invalid_map: Dict[str, Any] = {}
        red_map_active: Dict[str, Any] = {}
        try:

            # 孤儿源文件计数
            no_seed_map = {}
            for item in report["no_seed"]:
                no_seed_map[item["path"]] = item
            stale_no_seed = (self._bump_days(days_data, "no_seed", no_seed_map, today)
                             if count else {})
            for key, days in stale_no_seed.items():
                path = key.split(":", 1)[1]
                handled = self._handle_no_seed(path, days, handle)
                if handled:
                    handled_list.append(handled)
                    # 仅当处置真正执行（删除/移动成功）才移出记录；仅通知、未开开关或处置失败时
                    # 保留计数，避免下轮从 1 重新计数（页面出现「已持续 1 次扫描」的假象）
                    if handled.get("disposed"):
                        days_data.pop(key, None)

            # 个别红种计数（带站点/网络级故障保护）
            red_map = {}
            for item in report.get("red") or []:
                key = f"{item['dl']}:{item['hash'] or item['root']}"
                red_map[key] = item
            protected = self._red_protected_keys(red_map, report.get("hold_count") or {})
            for key in sorted(protected):
                item = red_map[key]
                handled_list.append({
                    "time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": (f"站点级故障保护：{item.get('dl', '')} 红种 {protected[key]}，"
                             "本轮不处置，仅通知"),
                })
            # 整站失联：某站的种子「全部连不上」时先判为疑似站点故障，再做一次站点连通性
            # 二次验证；只有确认站点也不可达，才豁免该站全部种子（不计红种、不处置），
            # 并按 7 天一次提醒。站点能访问（如仅 announce 异常）或只有部分种子连不上，
            # 仍按红种处理。站点明确回「无此种子」以及 403/405 等应答类失败一律算红种。
            site_offline_now: Dict[str, Dict[str, Any]] = {}
            if self._skip_unreachable:
                site_offline_now = self._detect_site_offline(red_map, host_stats or {})
            exempt_red: Dict[str, Any] = {
                key: item for key, item in red_map.items()
                if item.get("host") and item.get("host") in site_offline_now
            } if site_offline_now else {}
            # 站点级 80% 保护仍按原样生效（整站失联已单独判定，这里只保留其原有用途）
            if exempt_red:
                logger.warning(
                    f"整站红种：{len(exempt_red)} 个任务所属站点经连通性验证确认不可达，"
                    "本轮不按个别红种处置（站点恢复后继续累计）"
                )
            report["red_exempt"] = list(exempt_red.values())
            site_alerts, site_tracking = self._track_site_offline(site_offline_now, count=count)
            report["site_offline"] = site_alerts
            report["site_offline_tracking"] = site_tracking
            red_map_active = {k: v for k, v in red_map.items() if k not in protected}
            red_map_active = {k: v for k, v in red_map_active.items() if k not in exempt_red}
            # 供通知统计使用：只含豁免后仍按红种处置的项
            report["red_active"] = list(red_map_active.values())
            # 正常辅种覆盖判定集合：只排除真正即将删除的个别红种（按下载器+hash 身份），
            # 仅它们不能充当自己的共享者；整站失联豁免与占比保护的任务仍在做种、文件仍是
            # 有效共享者，无效做种也保留在集合中（其文件可能仍在），三者都必须保留，
            # 否则与之共享文件的红种会被误判为无共享而连文件删除
            bad_tasks = set()
            for item in list(red_map_active.values()):
                bad_tasks.add((str(item.get("dl") or ""), str(item.get("hash") or "")))
            healthy_tasks: List[Dict[str, Any]] = []
            for dl_name, tasks in (task_index or {}).items():
                for task in tasks:
                    if (dl_name, str(task.get("hash") or "")) in bad_tasks:
                        continue
                    root_v = (task.get("root") or "").rstrip("/")
                    if root_v:
                        healthy_tasks.append(task)
            # 已拉黑下载器的任务不参与检测，但仍是活跃做种，
            # 必须作为共享者参与「连文件删除」判定，否则其共享文件会被误删
            for tasks in (unsupported_index or {}).values():
                for task in tasks:
                    if (str(task.get("dl") or ""), str(task.get("hash") or "")) in bad_tasks:
                        continue
                    root_v = (task.get("root") or "").rstrip("/")
                    if root_v:
                        healthy_tasks.append(task)
            files_cache: Dict[str, Optional[set]] = {}
            # 无效做种计数与处置（其「删除任务及文件」需共享判定，必须在 healthy_tasks 构建后）
            invalid_map = {}
            for item in report["invalid"]:
                key = f"{item['dl']}:{item['hash'] or item['root']}"
                invalid_map[key] = item
            stale_invalid = (self._bump_days(days_data, "invalid", invalid_map, today)
                             if count else {})
            for key, days in stale_invalid.items():
                item = invalid_map.get(key) or {}
                handled = self._handle_invalid(item, days, handle,
                                               healthy_tasks, services, files_cache)
                if handled:
                    handled_list.append(handled)
                    if handled.get("disposed"):
                        days_data.pop(key, None)

            stale_red = (self._bump_days(days_data, "red", red_map_active, today)
                         if count else {})
            for key, days in stale_red.items():
                item = red_map_active.get(key) or {}
                handled = self._handle_red(item, days, handle,
                                           healthy_tasks, services, files_cache)
                if handled:
                    handled_list.append(handled)
                    if handled.get("disposed"):
                        days_data.pop(key, None)

            # 整站失联超期删除：独立开关；连续失联达到设定天数后删除该站全部种子任务。
            # 与红种同口径：只删该站自己的种子任务，别的站正常种子一律不动；
            # 源文件仍被任一正常做种任务覆盖则只删任务保留文件，无任何正常覆盖时连同源文件删除。
            handled_list.extend(self._handle_site_offline_expiry(
                site_tracking, exempt_red, handle, healthy_tasks, services, files_cache))

            # 清理已恢复的旧记录（保留当前仍异常项的天数历史）。
            # 手动「仅检测」必须跳过清理：本轮未检测到某项，可能是该轮采集抖动
            # （如 qB 单任务 tracker 查询失败被跳过、站点域名探测偶通），
            # 不足以证明该项已恢复，不该据此清掉已累计的计数。
            if count:
                for prefix in ("no_seed:", "invalid:", "red:"):
                    for old_key in [k for k in days_data if k.startswith(prefix)]:
                        body = old_key[len(prefix):]
                        if prefix == "no_seed:" and body not in no_seed_map:
                            days_data.pop(old_key, None)
                        elif prefix == "invalid:" and body not in invalid_map:
                            days_data.pop(old_key, None)
                        elif (prefix == "red:" and body not in red_map_active
                              and body not in exempt_red
                              # 占比保护项仍在异常中，只是本轮不处置，计数不得清除，
                              # 否则保护解除后从 1 重计、之前的连续异常累计全部作废
                              and body not in protected):
                            days_data.pop(old_key, None)

        finally:
            # 无论中间是否异常，本轮计数改动都必须落盘：异常那轮的累计若丢失，
            # 下轮会从旧值重计；持续异常时计数将永不增长、处置永不触发。
            # days_data 各键相互独立，部分推进后落盘不会造成数据不一致。
            try:
                self.save_data("days", days_data)
            except Exception as save_err:
                logger.error(f"保存扫描计数失败：{save_err}")
        # 供数据页展示的活跃异常（含持续天数）
        active_no_seed = [
            {"path": path, "days": self._calc_days(days_data, f"no_seed:{path}", today)}
            for path in no_seed_map
        ]
        active_invalid = []
        for key, item in invalid_map.items():
            active_invalid.append({
                "dl": item.get("dl", ""),
                "name": item.get("name", ""),
                "days": self._calc_days(days_data, f"invalid:{key}", today),
            })
        active_red = []
        for key, item in red_map_active.items():
            active_red.append({
                "dl": item.get("dl", ""),
                "name": item.get("name", ""),
                "days": self._calc_days(days_data, f"red:{key}", today),
            })
        active_red_exempt = []
        for item in (report.get("red_exempt") or []):
            active_red_exempt.append({
                "dl": item.get("dl", ""),
                "name": item.get("name", ""),
                "reason": item.get("reason", ""),
                "kind": item.get("kind", ""),
                # 站点级展示用：tracker 域名，数据页据此按站点聚合整站红种
                "host": item.get("host", ""),
            })
        self.save_data("active", {
            "no_seed_active": active_no_seed,
            "invalid_active": active_invalid,
            "red_active": active_red,
            "red_exempt_active": active_red_exempt,
            "site_offline_active": report.get("site_offline_tracking") or [],
        })
        return handled_list

    def _red_protected_keys(self, red_map: Dict[str, Any],
                            hold_count: Dict[str, int]) -> Dict[str, str]:
        """按下载器判定是否触发站点/网络级故障保护。

        单下载器红种占该下载器做种候选数比例 >=80% 时，该下载器所有红种
        本轮不处置（不计天数），仅返回保护说明。
        """
        protected: Dict[str, str] = {}
        red_by_dl: Dict[str, List[str]] = {}
        for key, item in red_map.items():
            dl = item.get("dl", "")
            red_by_dl.setdefault(dl, []).append(key)
        for dl, keys in red_by_dl.items():
            total = int(hold_count.get(dl) or 0)
            if total <= 0:
                total = len(keys)
            count = len(keys)
            if total > 0 and count / total >= self._RED_PROTECT_RATIO:
                for key in keys:
                    protected[key] = f"{count}/{total}"
                logger.warning(
                    f"下载器 {dl} 红种 {count}/{total} 达 {int(self._RED_PROTECT_RATIO * 100)}% 阈值，"
                    "判定站点/网络故障，本轮保护不处置"
                )
        return protected

    def _detect_site_offline(self, red_map: Dict[str, Any],
                             host_stats: Dict[str, Dict[str, int]]
                             ) -> Dict[str, Dict[str, Any]]:
        """判定本轮哪些站点属于「整站失联」，并对疑似站点做二次连通性验证。

        两级判据（2026-10-03 去掉「不少于 3 个任务」门槛，小站同样适用）：
        ① 该 tracker 域名下「连不上站点」的任务占比不低于 `_SITE_FAIL_RATIO`，
           即该站种子普遍连不上，而非个别种子；
        ② 对疑似站点直接请求其域名，确认站点本身也不可达。
        只有两级都成立才返回，避免把「单个 tracker 地址抽风」误判成站点故障。
        返回 {tracker 域名: {total, failed, probe}}；未通过二次验证的站点不返回。
        """
        suspects: Dict[str, Dict[str, Any]] = {}
        for host, stat in (host_stats or {}).items():
            total = int(stat.get("total") or 0)
            failed = int(stat.get("failed") or 0)
            if total and failed / total >= self._SITE_FAIL_RATIO:
                suspects[host] = {"total": total, "failed": failed}
        if not suspects:
            return {}
        confirmed: Dict[str, Dict[str, Any]] = {}
        for host, stat in suspects.items():
            reachable, note = self._probe_host(host)
            if reachable:
                logger.info(
                    f"站点 {host} 有 {stat['failed']}/{stat['total']} 个种子连不上，"
                    f"但站点本身可访问（{note}），不按整站红种处理，仍按个别红种判定"
                )
                continue
            stat["probe"] = note
            confirmed[host] = stat
            logger.warning(
                f"站点 {host} 经二次验证确认不可达（{note}），"
                f"该站 {stat['failed']}/{stat['total']} 个种子本轮判为整站红种，不按个别红种处置"
            )
        return confirmed

    def _probe_host(self, host: str) -> Tuple[bool, str]:
        """二次验证：直接请求站点域名，判断站点是否可达。

        返回 (是否可达, 说明)。拿到任意 HTTP 响应即视为可达（说明网络与站点服务都在，
        仅 announce 接口异常不足以判定站点失联）；连接被拒、超时、域名解析失败、
        TLS 握手失败等一律视为不可达。探测超时由 `_PROBE_TIMEOUT` 控制。
        """
        detail = "未发起探测"
        for scheme in ("https", "http"):
            url = f"{scheme}://{host}/"
            try:
                res = RequestUtils(timeout=self._PROBE_TIMEOUT).get_res(url)
            except Exception as err:  # noqa: BLE001 - 探测失败即视为不可达
                detail = f"{scheme} 探测异常：{str(err)[:80]}"
                continue
            if res is not None:
                return True, f"{scheme} HTTP {res.status_code}"
            detail = f"{scheme} 无响应"
        return False, detail

    def _track_site_offline(self, offline_now: Dict[str, Dict[str, Any]],
                            count: bool = True
                            ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """跟踪整站失联的连续轮次，并每 7 天提醒一次。

        入参为 `_detect_site_offline` 已确认不可达的站点（含 total/failed/probe）。
        连续轮次按实际扫描轮次累计；站点恢复可达即移出跟踪并**清零计数**
        （2026-10-28 用户拍板：站点可达就移出、清零，再次不可达时从零开始算）。
        首次提醒在连续失联达到
        `_site_offline_alert_days` 天时发出，之后每 7 天再提醒一次（均换算为扫描轮次），
        避免每轮刷屏。**本方法只做提醒，不对任何种子或文件做处置。**

        返回 (本轮提醒清单, 全部在跟踪中的失联站点清单)。
        """
        stored = self.get_data("site_offline") or {}
        today = datetime.now().strftime("%Y-%m-%d")
        alerts: List[Dict[str, Any]] = []

        for host, stat in offline_now.items():
            record = dict(stored.get(host) or {})
            record.setdefault("rounds", 0)
            # 手动「仅检测」不推进轮次：rounds 只反映真实扫描轮次，
            # 但 last_seen/total/failed 照常更新，页面仍能看到当前状态
            if count:
                record["rounds"] = int(record.get("rounds") or 0) + 1
            record.setdefault("first_seen", today)
            record["last_seen"] = today
            record["total"] = stat["total"]
            record["failed"] = stat["failed"]
            stored[host] = record

            # 提醒天数填 0 只关闭提醒节奏，跟踪仍需照常维护：
            # 超期删除与页面跟踪表都依赖 rounds 累计，清空会让超期删除永不触发
            threshold = (max(1, int(self._site_offline_alert_days) * int(self._scan_times))
                         if self._site_offline_alert_days else 0)
            # 手动「仅检测」不消耗提醒节奏：提醒应由定时任务驱动，
            # 手动查看不该把本该由定时任务发的那次提醒提前用掉
            if count and threshold and record["rounds"] >= threshold:
                last_alert = int(record.get("alert_rounds") or 0)
                if not last_alert or record["rounds"] - last_alert >= 7 * int(self._scan_times):
                    record["alert_rounds"] = record["rounds"]
                    alerts.append({
                        "host": host,
                        "rounds": record["rounds"],
                        "days": round(record["rounds"] / max(1, int(self._scan_times)), 1),
                        "failed": stat["failed"],
                        "total": stat["total"],
                        "first_seen": record.get("first_seen", today),
                    })

        # 已恢复（本轮不再整体失联）的站点立即移出跟踪，rounds 随记录一并清零
        # （2026-10-28 用户拍板：站点可达就移出、清零，再次失联时从零开始算）。
        # 手动「仅检测」跳过：本轮未判失联可能只是域名探测偶通（抖动），
        # 不足以证明站点已恢复，不该据此清掉累计轮次
        if count:
            for host in [h for h in stored if h not in offline_now]:
                stored.pop(host, None)
        if alerts:
            _mode = (f"超期 {self._site_offline_delete_days} 天将自动删除"
                     if self._site_offline_delete and self._site_offline_delete_days > 0
                     else "仅提醒不处置")
            logger.warning(
                f"站点长期失联提醒：{len(alerts)} 个站点连续失联已达 "
                f"{self._site_offline_alert_days} 天以上（"
                + "、".join(f"{a['host']}({a['days']}天)" for a in alerts[:5])
                + f"），{_mode}"
            )
        self.save_data("site_offline", stored)
        tracking = [
            {
                "host": host,
                "rounds": int(record.get("rounds") or 0),
                "days": round(int(record.get("rounds") or 0) / max(1, int(self._scan_times)), 1),
                "failed": int(record.get("failed") or 0),
                "total": int(record.get("total") or 0),
                "first_seen": record.get("first_seen", today),
            }
            for host, record in sorted(stored.items(),
                                       key=lambda kv: -int(kv[1].get("rounds") or 0))
        ]
        return alerts, tracking

    def _bump_days(self, days_data: dict, prefix: str,
                   current: Dict[str, Any], today: str) -> Dict[str, int]:
        """按实际扫描轮次推进计数并返回达到阈值的关键项。

        每轮真实扫描中该项仍存在则计数 +1，关机/停用期不扫描即不累计；
        旧版按自然日记录（形如 2026-09-08）自动迁移为首轮计数 1。
        """
        stale = {}
        for key in current:
            full_key = f"{prefix}:{key}"
            count = self._calc_days(days_data, full_key, today)
            count += 1
            if count >= self._days:
                stale[key] = count
            # 计数始终写回：若项达标但未真正处置（仅通知／未开开关／处置失败），
            # 下轮必须继续反映「连续异常」；否则记录被清零后会重新从 1 计数，
            # 页面长期显示「已持续 1 次扫描」的假象（此项从未中断过）。
            days_data[full_key] = min(count, 9999)
        return stale

    @staticmethod
    def _calc_days(days_data: dict, full_key: str, today: str) -> int:
        """计算某项已连续出现的扫描轮次数。

        存储值为整数计数；兼容旧版日期字符串记录（迁移为 1 次）。
        """
        raw = days_data.get(full_key)
        if raw is None:
            return 0
        try:
            return int(raw)
        except (TypeError, ValueError):
            return 1

    # ── 处置动作 ──────────────────────────────────────────────

    def _handle_no_seed(self, path: str, days: int, handle: bool) -> Optional[Dict[str, Any]]:
        """处置达到天数的孤儿源文件。"""
        action = self._no_seed_action
        text = f"孤儿源文件 {path}（连续 {days} 次扫描仍无做种任务）"
        if action == "notify" or not handle:
            logger.warning(f"检测到孤儿源文件：{path}，连续 {days} 次扫描")
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": f"检测到 {text}", "disposed": False}
        if not self._allow_delete:
            logger.warning(f"孤儿源文件 {path} 已达标但未开启删除开关，跳过处置")
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": f"达标未处置 {text}", "disposed": False}
        try:
            if action == "delete":
                import shutil
                shutil.rmtree(path, ignore_errors=True)
                # rmtree 用了 ignore_errors，失败不会抛异常，必须复查目录是否真的没了，
                # 否则删除失败会被误报成功并清零计数
                if Path(path).exists():
                    logger.error(f"删除孤儿源文件失败（目录仍存在）：{path}")
                    return {"time": datetime.now().strftime("%m-%d %H:%M"),
                            "text": f"处置失败 {text}（目录仍存在，未删除）", "disposed": False}
                logger.info(f"已删除孤儿源文件：{path}")
                return {"time": datetime.now().strftime("%m-%d %H:%M"),
                        "text": f"已删除 {text}", "disposed": True}
            if action == "move":
                if not self._move_path:
                    # 未配置回收目录时必须上报，否则达标项每轮静默跳过、页面无任何提示
                    logger.warning(f"孤儿源文件 {path} 待移动，但未配置回收目录，跳过处置")
                    return {"time": datetime.now().strftime("%m-%d %H:%M"),
                            "text": f"配置缺失 {text}（未设置回收目录，无法移动）",
                            "disposed": False}
                import shutil
                target = Path(self._move_path)
                target.mkdir(parents=True, exist_ok=True)
                dest = target / Path(path).name
                shutil.move(path, str(dest))
                logger.info(f"已移动孤儿源文件：{path} -> {dest}")
                return {"time": datetime.now().strftime("%m-%d %H:%M"),
                        "text": f"已移动 {text} -> {dest}", "disposed": True}
        except Exception as err:
            logger.error(f"处置孤儿源文件失败 {path}：{err}")
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": f"处置失败 {text}：{err}", "disposed": False}
        return None

    def _handle_invalid(self, item: Dict[str, Any], days: int,
                        handle: bool,
                        healthy_tasks: Optional[List[Dict[str, Any]]] = None,
                        services: Optional[dict] = None,
                        files_cache: Optional[Dict[str, Optional[set]]] = None,
                        ) -> Optional[Dict[str, Any]]:
        """处置达到天数的无效做种任务。

        配置为「删除任务及文件」时与红种同口径做共享判定：源文件仍被其它
        正常任务覆盖（按文件清单交集）则只删任务保留文件；无共享时连同源
        文件一起删除。
        """
        action = self._invalid_action
        name = item.get("name", "")
        dl = item.get("dl", "")
        hash_value = item.get("hash", "")
        text = f"无效做种 {dl}：{name}（连续 {days} 次扫描仍文件丢失/报错）"
        if action == "notify" or not handle:
            logger.warning(f"检测到无效做种：{dl} / {name}，连续 {days} 次扫描")
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": f"检测到 {text}", "disposed": False}
        if not self._allow_delete:
            logger.warning(f"无效做种 {dl} / {name} 已达标但未开启删除开关，跳过处置")
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": f"达标未处置 {text}", "disposed": False}
        if action in ("delete_torrent", "delete_all") and hash_value:
            # 「删除任务及文件」同样做共享判定：仍有其它正常辅种覆盖时只删任务保留文件
            delete_file = (action == "delete_all") and self._allow_remove_files(
                item, healthy_tasks or [], services, files_cache)
            try:
                services = self._downloader_helper.get_services(name_filters=[dl])
                instance = getattr(services.get(dl), "instance", None) if services else None
                if instance is None:
                    logger.warning(f"下载器 {dl} 不可用，无法删除任务")
                    return None
                # delete_torrents 失败时返回 False 且不抛异常（未连接/请求失败），
                # 必须检查返回值，否则会误报「已删除」并清零计数
                deleted = instance.delete_torrents(delete_file, [hash_value])
                if not deleted:
                    logger.error(f"删除无效做种任务失败（下载器返回失败）：{dl} / {name}")
                    return {"time": datetime.now().strftime("%m-%d %H:%M"),
                            "text": f"删除失败 {text}（下载器返回失败）", "disposed": False}
                logger.info(f"已删除无效做种任务：{dl} / {name}（delete_file={delete_file}）")
                return {"time": datetime.now().strftime("%m-%d %H:%M"),
                        "text": f"已删除任务 {'及文件 ' if delete_file else ''}{text}",
                        "disposed": True}
            except Exception as err:
                logger.error(f"删除无效做种任务失败 {dl} / {name}：{err}")
                return {"time": datetime.now().strftime("%m-%d %H:%M"),
                        "text": f"删除失败 {text}：{err}", "disposed": False}
        return None

    def _handle_red(self, item: Dict[str, Any], days: int,
                    handle: bool,
                    healthy_tasks: Optional[List[Dict[str, Any]]] = None,
                    services: Optional[dict] = None,
                    files_cache: Optional[Dict[str, Optional[set]]] = None,
                    ) -> Optional[Dict[str, Any]]:
        """处置达到天数的个别红种任务。

        删除种子时联动判定源文件归属：该源文件仍被其它正常任务覆盖（按任务
        文件清单交集判定，不只比对路径）则仅删任务保留文件；无任何其它正常
        做种任务覆盖时删除任务并连同源文件一起删除。
        healthy_tasks 由结算阶段传入，已按任务身份排除本轮红种/无效任务。
        """
        action = self._red_action
        dl = item.get("dl", "")
        name = item.get("name", "")
        hash_value = item.get("hash", "")
        root = item.get("root", "")
        text = f"个别红种 {dl}：{name}（连续 {days} 次扫描 tracker 仍通告失败）"
        if action != "delete" or not handle:
            logger.warning(f"检测到个别红种：{dl} / {name}，连续 {days} 次扫描")
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": f"检测到 {text}", "disposed": False}
        if not self._allow_delete:
            logger.warning(f"个别红种 {dl} / {name} 已达标但未开启删除开关，跳过处置")
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": f"达标未处置 {text}", "disposed": False}
        if not hash_value:
            return None
        # 源文件是否仍被其它正常做种任务覆盖：正常任务集合由结算阶段计算并传入
        delete_file = self._allow_remove_files(
            item, healthy_tasks or [], services, files_cache)
        try:
            services = self._downloader_helper.get_services(name_filters=[dl])
            instance = getattr(services.get(dl), "instance", None) if services else None
            if instance is None:
                logger.warning(f"下载器 {dl} 不可用，无法删除任务")
                return None
            # delete_torrents 失败时返回 False 且不抛异常，必须检查返回值
            deleted = instance.delete_torrents(delete_file, [hash_value])
            if not deleted:
                logger.error(f"删除个别红种任务失败（下载器返回失败）：{dl} / {name}")
                return {"time": datetime.now().strftime("%m-%d %H:%M"),
                        "text": f"删除失败 {text}（下载器返回失败）", "disposed": False}
            logger.info(
                f"已删除个别红种任务：{dl} / {name}（delete_file={delete_file}）"
            )
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": (f"已删除 {'任务及源文件 ' if delete_file else '任务 '}{text}"),
                    "disposed": True}
        except Exception as err:
            logger.error(f"删除个别红种任务失败 {dl} / {name}：{err}")
            return {"time": datetime.now().strftime("%m-%d %H:%M"),
                    "text": f"删除失败 {text}：{err}", "disposed": False}

    # ── 落盘与通知 ────────────────────────────────────────────

    def _handle_site_offline_expiry(self, site_tracking: List[Dict[str, Any]],
                                    exempt_red: Dict[str, Any],
                                    handle: bool,
                                    healthy_tasks: Optional[List[Dict[str, Any]]] = None,
                                    services: Optional[dict] = None,
                                    files_cache: Optional[Dict[str, Optional[set]]] = None,
                                    ) -> List[Dict[str, Any]]:
        """整站失联超期删除：连续失联达到设定天数后删除该站全部种子任务。

        与红种处置同一口径：只删除该站（host 匹配）自己的种子任务，其它站正常种子不受影响；
        源文件仍被任一正常做种任务覆盖（按文件清单交集判定）则只删任务保留文件，
        无任何正常种子覆盖时删除任务并连同源文件一起删除。
        删除前把本批清单备份到临时目录，日志记录便于回查。返回本轮处置记录列表。
        """
        results: List[Dict[str, Any]] = []
        if not (self._site_offline_delete and self._site_offline_delete_days > 0):
            return results
        if not handle or not self._allow_delete or not site_tracking or not exempt_red:
            return results
        due_hosts = {
            e.get("host", "") for e in site_tracking
            if str(e.get("host", ""))
            and self._to_float(e.get("days")) >= self._site_offline_delete_days
        }
        if not due_hosts:
            return results
        # 收集每个超期站点名下（host 精确匹配）的红种豁免任务
        targets: List[Tuple[str, Dict[str, Any]]] = [
            (host, item) for host in due_hosts
            for item in exempt_red.values() if item.get("host") == host
        ]
        if not targets:
            return results
        # 逐项判定是否可连文件删除（文件清单同轮缓存复用），备份与删除共用同一结果
        pending: List[Tuple[str, Dict[str, Any], bool]] = []
        for host, item in targets:
            if not str(item.get("hash") or ""):
                continue
            allow_files = self._allow_remove_files(
                item, healthy_tasks or [], services, files_cache)
            pending.append((host, item, allow_files))
        if not pending:
            return results
        # 删除前备份清单到临时目录（含每项的删除文件判定）
        try:
            backup_items = [{
                "host": host, "downloader": item.get("dl", ""),
                "hash": item.get("hash", ""), "name": item.get("name", ""),
                "root": item.get("root", ""), "delete_file": allow_files,
            } for host, item, allow_files in pending]
            backup_path = Path(settings.TEMP_PATH) / (
                f"seedsourceguard_offline_delete_{datetime.now():%Y%m%d_%H%M%S}.json")
            backup_path.write_text(
                json.dumps(backup_items, ensure_ascii=False, indent=2), encoding="utf-8")
            logger.info(f"整站失联超期删除：已备份清单 {backup_path}（{len(backup_items)} 项）")
        except Exception as err:
            logger.warning(f"整站失联超期删除清单备份失败（不阻断处置）：{err}")
        for host, item, delete_file in pending:
            dl = item.get("dl", "")
            name = item.get("name", "")
            hash_value = item.get("hash", "")
            text = f"整站失联超期 {dl}：{name}（站点 {host} 连续失联 ≥{self._site_offline_delete_days} 天）"
            try:
                services = self._downloader_helper.get_services(name_filters=[dl])
                instance = getattr(services.get(dl), "instance", None) if services else None
                if instance is None:
                    logger.warning(f"下载器 {dl} 不可用，无法删除整站失联任务")
                    results.append({"time": datetime.now().strftime("%m-%d %H:%M"),
                                    "text": f"删除失败 {text}（下载器不可用）", "disposed": False})
                    continue
                # delete_torrents 失败时返回 False 且不抛异常，必须检查返回值
                deleted = instance.delete_torrents(delete_file, [hash_value])
                if not deleted:
                    logger.error(f"删除整站失联超期任务失败（下载器返回失败）：{dl} / {name}")
                    results.append({"time": datetime.now().strftime("%m-%d %H:%M"),
                                    "text": f"删除失败 {text}（下载器返回失败）", "disposed": False})
                    continue
                logger.info(f"已删除整站失联超期任务：{dl} / {name}（delete_file={delete_file}）")
                results.append({"time": datetime.now().strftime("%m-%d %H:%M"),
                                "text": (f"已删除 {'任务及源文件 ' if delete_file else '任务 '}{text}"),
                                "disposed": True})
            except Exception as err:
                logger.error(f"删除整站失联超期任务失败 {dl} / {name}：{err}")
                results.append({"time": datetime.now().strftime("%m-%d %H:%M"),
                                "text": f"删除失败 {text}：{err}", "disposed": False})
        return results


    def _save_report(self, report: Dict[str, Any], last_run: str = None,
                     handled_list: List[Dict[str, Any]] = None) -> None:
        """保存本轮检测结果到数据页状态。"""
        state = self.get_data("state") or {}
        active = self.get_data("active") or {}
        prev_handled = state.get("handled") or []
        new_handled = (handled_list or []) + prev_handled
        # 同样内容的记录只保留最新一条：「配置缺失」这类每轮重复的提示
        # 若不去重会迅速占满 50 条缓冲，把正常处置记录冲掉
        seen_texts = set()
        deduped = []
        for item in new_handled:
            text_key = str((item or {}).get("text", ""))
            if text_key and text_key in seen_texts:
                continue
            if text_key:
                seen_texts.add(text_key)
            deduped.append(item)
        state.update({
            "last_run": last_run or datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "unavailable": report.get("unavailable") or [],
            "handled": deduped[-50:],
        })
        state.update(active)
        self.save_data("state", state)

    def _notify_summary(self, report: Dict[str, Any], handled: bool,
                        handled_list: List[Dict[str, Any]] = None) -> None:
        """汇总通知本轮检测结果。"""
        if not self._notify:
            return
        lines = []
        no_seed = report.get("no_seed") or []
        invalid = report.get("invalid") or []
        # 个别红种纳入本段统计；整站红种单独列出，避免重复计数。
        red = report.get("red_active")
        if red is None:
            red = report.get("red") or []
        unavailable = report.get("unavailable") or []
        # 单项超过 5 个只报汇总计数，避免消息过长；少量时逐条列出
        if no_seed:
            lines.append(f"孤儿源文件 {len(no_seed)} 个（无做种任务）")
            if len(no_seed) <= 5:
                for item in no_seed:
                    lines.append(f"  - {item.get('path', '')}")
            else:
                lines.append("  - 数量较多，不逐条推送，请到插件页查看明细")
        if invalid:
            lines.append(f"无效做种任务 {len(invalid)} 个（文件丢失/报错）")
            if len(invalid) <= 5:
                for item in invalid:
                    lines.append(f"  - [{item.get('dl', '')}] {item.get('name', '')}")
            else:
                lines.append("  - 数量较多，不逐条推送，请到插件页查看明细")
        if red:
            lines.append(f"个别红种 {len(red)} 个（tracker 全部失败，整站未失联，不看失败原因）")
            if len(red) <= 5:
                for item in red:
                    lines.append(f"  - [{item.get('dl', '')}] {item.get('name', '')}")
            else:
                lines.append("  - 数量较多，不逐条推送，请到插件页查看明细")
        exempt_red = report.get("red_exempt") or []
        if exempt_red:
            if self._site_offline_delete and self._site_offline_delete_days > 0:
                _exempt_mode = (f"不按个别红种处置；连续失联满 {self._site_offline_delete_days} 天后"
                                "整站删除该批种子任务（文件按正常种子覆盖判定）")
            else:
                _exempt_mode = "不按个别红种处置，仅跟踪提醒"
            lines.append(
                f"整站红种 {len(exempt_red)} 个（该站任务连不上且站点域名不可达，"
                f"{_exempt_mode}）"
            )
            for item in exempt_red[:5]:
                reason = item.get("reason", "") or item.get("kind", "")
                lines.append(f"  - [{item.get('dl', '')}] {item.get('name', '')}｜{reason}")
            if len(exempt_red) > 5:
                lines.append("  - 其余请到插件页「整站红种」表查看")
        site_offline = report.get("site_offline") or []
        if site_offline:
            if self._site_offline_delete and self._site_offline_delete_days > 0:
                offline_mode = (f"已开启超期删除：连续失联满 {self._site_offline_delete_days} 天后"
                                "自动删除该站种子任务（源文件仍被其它正常种子覆盖则只删任务保留文件）")
            else:
                offline_mode = "仅提醒不处置；若站点已放弃可自行清理对应种子，或开启「整站失联超期删除」"
            lines.append(
                f"【整站红种·失联提醒】{len(site_offline)} 个站点已连续失联 "
                f"{self._site_offline_alert_days} 天以上（每 7 天提醒一次；{offline_mode}）"
            )
            for item in site_offline[:5]:
                lines.append(
                    f"  - {item.get('host', '')}｜连续约 {item.get('days', 0)} 天｜"
                    f"连不上 {item.get('failed', 0)}/{item.get('total', 0)} 个任务"
                    f"（自 {item.get('first_seen', '')} 起）"
                )
            if len(site_offline) > 5:
                lines.append("  - 其余请到插件页查看")
        if unavailable:
            lines.append(f"下载器异常 {len(unavailable)} 个（已跳过，未做任何处置）")
            for item in unavailable[:5]:
                lines.append(f"  - {item.get('name', '')}: {item.get('err', '')[:80]}")
        if handled_list:
            # 除「检测到」（纯通知项，上面统计已含）与「站点级故障保护」外都列出，
            # 让删除失败、处置失败、配置缺失这类问题在通知里也能看到
            done = [h for h in handled_list
                    if str(h.get("text", "")).startswith(
                        ("已", "达标未", "删除失败", "处置失败", "配置缺失"))]
            if done:
                lines.append(f"处置动作：{len(done)} 项")
                for h in done[-3:]:
                    lines.append(f"  - {h.get('text', '')[:100]}")
        if not lines:
            lines.append("本轮检测正常，无孤儿文件、无无效做种、无红种、下载器全部在线。")
        self.post_message(
            title=f"做种守卫（{'处置模式' if handled else '仅检测'}）",
            text="\n".join(lines),
            mtype=NotificationType.SiteMessage,
        )

    def _notify_unavailable(self, name: str, err: str, handle: bool) -> None:
        """下载器初始化失败时通知。"""
        if not self._notify:
            return
        self.post_message(
            title="做种守卫",
            text=f"下载器检测失败：{name}\n{err}\n本轮未执行任何处置。",
            mtype=NotificationType.SiteMessage,
        )
