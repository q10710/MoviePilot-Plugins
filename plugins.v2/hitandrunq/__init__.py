import threading
import time
from dataclasses import fields
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple, Type, TypeVar, Union

import pytz
from app.sdk.network import SitesHelper
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from pydantic import BaseModel

from app.sdk.config import settings
from app.sdk.media import Context, TorrentInfo
from app.sdk.events import Event, eventmanager
from app.sdk.plugins import PluginManager
from app.db.oper.site import SiteOper
from app.sdk.services import DownloaderHelper
from app.sdk.logging import logger
from app.modules.qbittorrent import Qbittorrent
from app.modules.transmission import Transmission
from app.plugins import _PluginBase
from .entities import HNRStatus, TaskType, TorrentHistory, TorrentTask
from .helper import FormatHelper, TimeHelper, TorrentHelper
from .hnrconfig import HNRConfig, NotifyMode, SiteConfig
from app.schemas import NotificationType, ServiceInfo
from app.schemas.types import EventType
from app.sdk.utilities import StringUtils

lock = threading.Lock()
T = TypeVar('T', bound=BaseModel)


class DownloaderContext:
    """单个下载器的运行上下文（服务信息、实例与种子辅助器）。"""

    def __init__(self, name: str, service_info: ServiceInfo, torrent_helper: TorrentHelper):
        """初始化下载器上下文。"""
        self.name = name
        self.service_info = service_info
        self.torrent_helper = torrent_helper

    @property
    def instance(self) -> Any:
        """下载器实例。"""
        return self.service_info.instance

    @property
    def dl_type(self) -> Optional[str]:
        """下载器类型：qbittorrent / transmission。"""
        return self.torrent_helper.dl_type

    @property
    def is_qbittorrent(self) -> bool:
        """是否为 qBittorrent 下载器（标签能力仅 qb 支持）。"""
        return self.dl_type == "qbittorrent"


class HitAndRunQ(_PluginBase):
    """H&R 助手 Q 改版插件：支持多下载器与下载器间转移做种识别。"""

    # 插件名称
    plugin_name = "H&R助手Q自用版"
    # 插件描述
    plugin_desc = ("监听下载、订阅、刷流等行为，对H&R种子进行自动标签管理；"
                   "支持多下载器，并可识别种子在下载器之间的转移做种，避免误报种子被删除。")
    # 插件图标
    plugin_icon = "https://raw.githubusercontent.com/q10710/MoviePilot-Plugins/main/icons/hitandrunq.png"
    # 插件版本
    plugin_version = "2.2.12"
    # 插件作者
    plugin_author = "Q"
    # 作者主页
    author_url = "https://github.com/q10710"
    # 插件配置项ID前缀
    plugin_config_prefix = "hitandrunq_"
    # 加载顺序
    plugin_order = 24
    # 可使用的用户级别
    auth_level = 2

    # region 私有属性
    plugin_manager = None
    sites_helper = None
    site_oper = None
    # TorrentHelper 缓存，统一通过 torrent_helper 属性访问，避免持有失效的下载器引用
    _torrent_helper: Optional[TorrentHelper] = None
    downloader_helper = None
    # H&R助手配置
    _hnr_config = None
    # 订阅超时收容配置
    _relocate_enabled: bool = False
    _relocate_dir: str = ""
    _relocate_after_hours: float = 6
    _relocate_tag: str = "订阅收容"
    _relocate_delete_files: bool = True
    # 定时器
    _scheduler = None
    # 退出事件
    _event = threading.Event()

    # endregion

    def init_plugin(self, config: dict = None):
        self.plugin_manager = PluginManager()
        self.sites_helper = SitesHelper()
        self.site_oper = SiteOper()
        self.downloader_helper = DownloaderHelper()

        if not config:
            return

        result, reason = self.__validate_and_fix_config(config=config)
        if not result and not self._hnr_config:
            self.__update_config_if_error(config=config, error=reason)
            return

        self.stop_service()

        # 多下载器模式下按需构建下载器上下文，见 __get_context / __get_contexts
        self.torrent_helper = None

        if self._hnr_config.onlyonce:
            self._scheduler = BackgroundScheduler(timezone=settings.TZ)
            self._hnr_config.onlyonce = False

            logger.info(f"立即运行一次{self.plugin_name}服务")
            self._scheduler.add_job(
                func=self.check,
                trigger="date",
                run_date=datetime.now(tz=pytz.timezone(settings.TZ)) + timedelta(seconds=3),
                name=f"{self.plugin_name}检查服务",
            )

            self._scheduler.add_job(
                func=self.auto_monitor,
                trigger="date",
                run_date=datetime.now(tz=pytz.timezone(settings.TZ)) + timedelta(seconds=3),
                name=f"{self.plugin_name}监控服务",
            )

            if self._scheduler.get_jobs():
                # 启动服务
                self._scheduler.print_jobs()
                self._scheduler.start()

        excludes = {"site_config_str", "site_infos"}
        # 订阅超时收容配置
        self._relocate_enabled = bool(getattr(self._hnr_config, "relocate_enabled", False))
        self._relocate_dir = str(getattr(self._hnr_config, "relocate_dir", "") or "").strip()
        relocate_hours = float(getattr(self._hnr_config, "relocate_after_hours", 6) or 0)
        self._relocate_after_hours = relocate_hours if relocate_hours > 0 else 6
        self._relocate_tag = str(getattr(self._hnr_config, "relocate_tag", "") or "订阅收容").strip()
        self._relocate_delete_files = bool(getattr(self._hnr_config, "relocate_delete_files", True))
        logger.info(f"{self.plugin_name} 订阅超时收容：enabled={self._relocate_enabled}，"
                    f"目录={self._relocate_dir or '未配置'}，时长={self._relocate_after_hours}小时，"
                    f"保护标签={self._relocate_tag}")

        config_json = self._hnr_config.model_dump_json(exclude=excludes)
        logger.debug(f"{'已' if self._hnr_config.enable_site_config else '未'}开启站点独立配置，配置信息：{config_json}")

        self.__update_config()

    def __get_context(self, name: str) -> Optional[DownloaderContext]:
        """
        获取指定下载器的运行上下文（服务信息、实例与种子辅助器）。
        """
        if not name:
            return None

        service = self.downloader_helper.get_service(name=name)
        if not service or not getattr(service, "instance", None):
            logger.warning(f"获取下载器实例失败：{name}")
            return None

        if service.instance.is_inactive():
            logger.warning(f"下载器 {name} 未连接，请检查配置")
            return None

        return DownloaderContext(name=name,
                                 service_info=service,
                                 torrent_helper=TorrentHelper(service.instance))

    def __get_contexts(self) -> Dict[str, DownloaderContext]:
        """
        获取所有已配置且可用的下载器上下文。
        """
        contexts: Dict[str, DownloaderContext] = {}
        if not self._hnr_config:
            return contexts
        for name in self._hnr_config.get_downloaders():
            context = self.__get_context(name)
            if context:
                contexts[name] = context
        return contexts

    @property
    def torrent_helper(self) -> Optional[TorrentHelper]:
        """
        当前下载器对应的 TorrentHelper 实例

        插件加载时下载器可能尚未就绪（此时为 None），运行中下载器也可能因重连被替换，
        因此每次访问时校验并重建，避免长期持有一个已失效的下载器引用。
        """
        downloader = self.downloader
        if not downloader:
            # 下载器不可用时返回缓存值（可能为 None），由调用方判空后跳过本轮
            return self._torrent_helper

        if self._torrent_helper is None or self._torrent_helper.downloader is not downloader:
            self._torrent_helper = TorrentHelper(downloader)

        return self._torrent_helper

    @torrent_helper.setter
    def torrent_helper(self, value: Optional[TorrentHelper]) -> None:
        """
        兼容旧代码中 self.torrent_helper = ... 的赋值写法
        """
        self._torrent_helper = value

    def get_state(self) -> bool:
        return self._hnr_config and self._hnr_config.enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """
        定义远程控制命令
        :return: 命令关键字、事件、描述、附带数据
        """
        return [{
            "cmd": "/hr_hours_scan",
            "event": EventType.PluginAction,
            "desc": "立即刷新站点H&R时长",
            "category": "站点",
            "data": {"action": "hr_hours_scan"},
        }]

    @eventmanager.register(EventType.PluginAction)
    def handle_hours_scan_command(self, event: Event = None) -> None:
        """处理 /hr_hours_scan 命令：立即抓取并合并站点 H&R 时长。"""
        if not event or not event.event_data:
            return
        if event.event_data.get("action") != "hr_hours_scan":
            return
        self.post_message(title=self.plugin_name, text="开始刷新站点 H&R 时长 ...")
        self.run_hr_hours_scan()

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """
        拼装插件配置页面，需要返回两块数据：1、页面配置；2、数据结构
        """
        # 多下载器支持：qBittorrent 与 Transmission 均可参与监控
        downloader_options = [{"title": config.name, "value": config.name}
                              for config in self.downloader_helper.get_configs().values()
                              if config.type in ("qbittorrent", "transmission")]
        return [
            {
                'component': 'VForm',
                'content': [
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 3},
                                'content': [
                                    {
                                        'component': 'VSwitch',
                                        'props': {
                                            'model': 'relocate_enabled',
                                            'label': '订阅超时收容',
                                            'hint': '下载超过指定时长仍未完成的订阅种子移入收容目录保种，到期后删除',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 3},
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'relocate_after_hours',
                                            'label': '收容时长（小时）',
                                            'type': 'number',
                                            'min': '1',
                                            'hint': '下载超过该时长仍未完成即转入收容目录',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 3},
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'relocate_dir',
                                            'label': '收容目录',
                                            'hint': '不参与媒体库整理，例如 /nastools/data/downloads/hr',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 3},
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'relocate_tag',
                                            'label': '收容保护标签',
                                            'hint': '打在收容种子上，需同时加入订阅助手的「排除标签」',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 4},
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'site_hr_hours',
                                            'label': '站点H&R时长（可选）',
                                            'hint': '格式：站点名:小时，多个用逗号或换行分隔，例如 CARPT:168,听听歌:72；填了即覆盖该站做种时长',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 4},
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'full_hr_sites',
                                            'label': '全站H&R站点（可选）',
                                            'hint': '全站所有种子都计 H&R 的站点，多个用逗号分隔，例如 52pt,1PTBA；仅名单内的站点在缺少 H&R 标签时才按站点补标',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {'cols': 12, 'md': 4},
                                'content': [
                                    {
                                        'component': 'VSwitch',
                                        'props': {
                                            'model': 'hr_auto_scan',
                                            'label': '自动刷新站点时长',
                                            'hint': '每天抓取各站 H&R 页面并合并进上面的配置',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 3
                                },
                                'content': [
                                    {
                                        'component': 'VSwitch',
                                        'props': {
                                            'model': 'enabled',
                                            'label': '启用插件',
                                            'hint': '开启后插件将处于激活状态',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 3
                                },
                                'content': [
                                    {
                                        'component': 'VSwitch',
                                        'props': {
                                            'model': 'enable_site_config',
                                            'label': '站点独立配置',
                                            'hint': '启用站点独立配置',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                "component": "VCol",
                                "props": {
                                    "cols": 12,
                                    "md": 3
                                },
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "dialog_closed",
                                            "label": "打开站点配置窗口",
                                            'hint': '点击弹出窗口以修改站点配置',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 3
                                },
                                'content': [
                                    {
                                        'component': 'VSwitch',
                                        'props': {
                                            'model': 'onlyonce',
                                            'label': '立即运行一次',
                                            'hint': '插件将立即运行一次',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12
                                },
                                'content': [
                                    {
                                        'component': 'VSelect',
                                        'props': {
                                            'multiple': True,
                                            'chips': True,
                                            'clearable': True,
                                            'model': 'sites',
                                            'label': '站点列表',
                                            'items': self.__get_site_options(),
                                            'hint': '选择参与配置的站点',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            }
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4
                                },
                                'content': [
                                    {
                                        'component': 'VSelect',
                                        'props': {
                                            'model': 'notify',
                                            'label': '发送通知',
                                            'items': [
                                                {'title': '不发送', 'value': 'none'},
                                                {'title': '仅异常时发送', 'value': 'on_error'},
                                                {'title': '发送所有通知', 'value': 'always'}
                                            ],
                                            'hint': '是否在特定事件发生时发送通知',
                                            'persistent-hint': True
                                        }
                                    }
                                ],
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4
                                },
                                'content': [
                                    {
                                        'component': 'VSelect',
                                        'props': {
                                            'model': 'downloaders',
                                            'label': '下载器（可多选）',
                                            'items': downloader_options,
                                            'multiple': True,
                                            'chips': True,
                                            'clearable': True,
                                            'hint': '可同时监控多个下载器；qb→tr 等转移做种会被识别为“已转移”，不再误报种子被删除',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4
                                },
                                'content': [
                                    {
                                        'component': 'VSelect',
                                        'props': {
                                            'model': 'brush_plugin',
                                            'label': '站点刷流插件',
                                            'items': self.__get_plugin_options(),
                                            'hint': '选择参与配置的刷流插件',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            }
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4,
                                },
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'hit_and_run_tag',
                                            'label': '种子标签',
                                            'hint': '标记为H&R种子时添加的标签',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4
                                },
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'hr_duration',
                                            'label': 'H&R时间（小时）',
                                            'type': 'number',
                                            "min": "0",
                                            'hint': '做种时间达到H&R时间后移除标签',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4
                                },
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'hr_deadline_days',
                                            'label': '满足H&R要求的期限（天）',
                                            'type': 'number',
                                            "min": "0",
                                            'hint': '需在此天数内满足H&R要求的期限',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4
                                },
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'additional_seed_time',
                                            'label': '附加做种时间（小时）',
                                            'type': 'number',
                                            "min": "0",
                                            'hint': '在H&R时间上额外增加的做种时间',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4
                                },
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'hr_ratio',
                                            'label': '分享率',
                                            'type': 'number',
                                            "min": "0",
                                            'hint': '达到目标分享率后移除标签',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            },
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                    'md': 4
                                },
                                'content': [
                                    {
                                        'component': 'VTextField',
                                        'props': {
                                            'model': 'auto_cleanup_days',
                                            'label': '自动清理记录天数',
                                            'type': 'number',
                                            "min": "0",
                                            'hint': '超过此天数后自动清理已删除/已满足记录',
                                            'persistent-hint': True
                                        }
                                    }
                                ]
                            }
                        ]
                    },
                    {
                        'component': 'VRow',
                        "content": [
                            # {
                            #     'component': 'VCol',
                            #     'props': {
                            #         'cols': 12,
                            #         'md': 4
                            #     },
                            #     'content': [
                            #         {
                            #             'component': 'VSwitch',
                            #             'props': {
                            #                 'model': 'auto_monitor',
                            #                 'label': '自动监控（实验性功能）',
                            #                 'hint': '启用后将定时监控站点个人H&R页面',
                            #                 'persistent-hint': True
                            #             }
                            #         }
                            #     ]
                            # },

                        ]
                    },
                    # {
                    #     'component': 'VRow',
                    #     'content': [
                    #         {
                    #             'component': 'VCol',
                    #             'props': {
                    #                 'cols': 12,
                    #             },
                    #             'content': [
                    #                 {
                    #                     'component': 'VAlert',
                    #                     'props': {
                    #                         'type': 'info',
                    #                         'variant': 'tonal',
                    #                         'text': '注意：开启自动监控后，将按随机周期访问站点个人H&R页面'
                    #                     }
                    #                 }
                    #             ]
                    #         },
                    #     ]
                    # },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                },
                                'content': [
                                    {
                                        'component': 'VAlert',
                                        'props': {
                                            'type': 'error',
                                            'variant': 'tonal',
                                            'text': '警告：本插件仍在完善阶段，同时并未适配所有场景，如RSS订阅等'
                                        }
                                    }
                                ]
                            },
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                },
                                'content': [
                                    {
                                        'component': 'VAlert',
                                        'props': {
                                            'type': 'error',
                                            'variant': 'tonal',
                                            'text': '警告：本插件并不能完全适配所有站点，请以实际使用情况为准'
                                        }
                                    }
                                ]
                            },
                        ]
                    },
                    {
                        'component': 'VRow',
                        'content': [
                            {
                                'component': 'VCol',
                                'props': {
                                    'cols': 12,
                                },
                                'content': [
                                    {
                                        'component': 'VAlert',
                                        'props': {
                                            'type': 'error',
                                            'variant': 'tonal',
                                            'text': '警告：本插件可能导致H&R种子被错误识别，严重甚至导致站点封号，请慎重使用'
                                        }
                                    }
                                ]
                            },
                        ]
                    },
                    {
                        "component": "VDialog",
                        "props": {
                            "model": "dialog_closed",
                            "max-width": "65rem",
                            "overlay-class": "v-dialog--scrollable v-overlay--scroll-blocked",
                            "content-class": "v-card v-card--density-default v-card--variant-elevated rounded-t"
                        },
                        "content": [
                            {
                                "component": "VCard",
                                "props": {
                                    "title": "设置站点配置"
                                },
                                "content": [
                                    {
                                        "component": "VDialogCloseBtn",
                                        "props": {
                                            "model": "dialog_closed"
                                        }
                                    },
                                    {
                                        "component": "VCardText",
                                        "props": {},
                                        "content": [
                                            {
                                                'component': 'VRow',
                                                'content': [
                                                    {
                                                        'component': 'VCol',
                                                        'props': {
                                                            'cols': 12,
                                                        },
                                                        'content': [
                                                            {
                                                                'component': 'VAceEditor',
                                                                'props': {
                                                                    'modelvalue': 'site_config_str',
                                                                    'lang': 'yaml',
                                                                    'theme': 'monokai',
                                                                    'style': 'height: 30rem',
                                                                }
                                                            }
                                                        ]
                                                    }
                                                ]
                                            },
                                            {
                                                'component': 'VRow',
                                                'content': [
                                                    {
                                                        'component': 'VCol',
                                                        'props': {
                                                            'cols': 12,
                                                        },
                                                        'content': [
                                                            {
                                                                'component': 'VAlert',
                                                                'props': {
                                                                    'type': 'info',
                                                                    'variant': 'tonal'
                                                                },
                                                                'content': [
                                                                    {
                                                                        'component': 'span',
                                                                        'text': '注意：只有启用站点独立配置时，该配置项才会生效'
                                                                    }
                                                                ]
                                                            }
                                                        ]
                                                    }
                                                ]
                                            }
                                        ]
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }
        ], {
            "enabled": False,
            "onlyonce": False,
            "notify": "always",
            "downloaders": [],
            "relocate_enabled": False,
            "relocate_after_hours": 6,
            "relocate_dir": "/nastools/data/downloads/hr",
            "relocate_tag": "订阅收容",
            "relocate_delete_files": True,
            "site_hr_hours": "",
            "full_hr_sites": "",
            "hr_auto_scan": True,
            "hit_and_run_tag": "H&R",
            "spider_period": 720,
            "hr_ratio": 99,
            "hr_duration": 144,
            "hr_deadline_days": 14,
            "additional_seed_time": 24,
            "auto_cleanup_days": 7,
            "site_config_str": self.__get_demo_config()
        }

    def get_page(self) -> List[dict]:
        # 种子明细
        torrent_tasks: Dict[str, TorrentTask] = self.__get_and_parse_data(key="torrents", model=TorrentTask)

        if not torrent_tasks:
            # 2026-09-17 统一界面标准：空状态带图标说明，不留空白
            return [
                self.__build_hero_card(),
                {
                    'component': 'VAlert',
                    'props': {
                        'type': 'info',
                        'variant': 'tonal',
                        'density': 'compact',
                        'prepend-icon': 'mdi-information-outline',
                        'text': '当前没有纳入 H&R 管理的种子。新下载的种子会在检查轮次中按「下载那一刻存档的 H&R 标记」纳入管理。',
                    },
                },
            ]
        else:
            data_list = list(torrent_tasks.values())
            # 按time倒序排序
            data_list = sorted(data_list, key=lambda x: x.time or 0, reverse=True)

        # 种子数据明细
        torrent_trs = []
        for data in data_list:
            site_config = self.__get_site_config(site_name=data.site_name)
            additional_seed_time = site_config.additional_seed_time or 0.0
            remain_time = data.remain_time(additional_seed_time=additional_seed_time)
            torrent_tr = {
                'component': 'tr',
                'props': {
                    'class': 'text-sm'
                },
                'content': [
                    {
                        'component': 'td',
                        'props': {
                            'class': 'whitespace-nowrap break-keep text-high-emphasis'
                        },
                        'text': data.site_name
                    },
                    {
                        'component': 'td',
                        'html': f'<span style="font-size: .85rem;">{data.title}</span>' +
                                (f'<br><span style="font-size: 0.75rem;">{data.description}</span>'
                                 if data.description else "")
                    },
                    {
                        'component': 'td',
                        'text': StringUtils.str_filesize(data.size)
                    },
                    {
                        'component': 'td',
                        'text': round(data.ratio or 0, 2)
                    },
                    {
                        'component': 'td',
                        'text': round(data.hr_ratio or 0, 2)
                    },
                    {
                        'component': 'td',
                        'text': FormatHelper.format_general(value=data.seeding_time / 3600)
                    },
                    {
                        'component': 'td',
                        'props': {
                            'class': 'whitespace-nowrap break-keep'
                        },
                        'text': FormatHelper.format_general(value=remain_time)
                    },
                    {
                        'component': 'td',
                        'props': {
                            'class': 'whitespace-nowrap break-keep'
                        },
                        'text': FormatHelper.format_duration(value=data.hr_duration,
                                                             additional_time=additional_seed_time)
                    },
                    {
                        'component': 'td',
                        'props': {
                            'class': 'whitespace-nowrap break-keep'
                        },
                        'text': data.hr_status.to_chinese()
                    },

                    {
                        'component': 'td',
                        'props': {
                            'class': 'text-no-wrap'
                        },
                        'text': "已删除" if data.deleted else "正常"
                    }
                ]
            }
            torrent_trs.append(torrent_tr)

        # 拼装页面（2026-09-17 按统一界面标准改版：概览头部 + 统计卡 + 可滚动明细表 + 口径说明）
        page = [self.__build_hero_card()]
        page.append({
            'component': 'VRow',
            'content': self.__get_total_elements() + [
                    # 种子明细
                    {
                        'component': 'VCol',
                        'props': {
                            'cols': 12,
                            'class': 'overflow-x-auto',
                        },
                        'content': [
                            {
                                'component': 'VTable',
                                'props': {
                                    'hover': True,
                                    'density': 'comfortable',
                                    'style': 'min-width: 1100px;'
                                },
                                'content': [
                                    {
                                        'component': 'thead',
                                        'props': {
                                            'class': 'text-no-wrap'
                                        },
                                        'content': [
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': '站点'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': '标题'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': '大小'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': '分享率'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': 'H&R分享率'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': '做种时间'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': '剩余时间'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': 'H&R时间'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': '进度'
                                            },
                                            {
                                                'component': 'th',
                                                'props': {
                                                    'class': 'text-start ps-4'
                                                },
                                                'text': '状态'
                                            }
                                        ]
                                    },
                                    {
                                        'component': 'tbody',
                                        'content': torrent_trs
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }
        )
        page.append(self.__build_footer())
        return page

    def __get_total_elements(self) -> List[dict]:
        """
        组装汇总元素
        """
        # 获取统计数据
        statistic_info = self.__get_data(key="statistic")
        # 任务总数
        total_count = statistic_info.get("total_count") or "N/A"
        # # 待确认
        # pending_count = statistic_info.get("pending") or "N/A"
        # 进行中
        in_progress_count = statistic_info.get("in_progress") or "N/A"
        # 已满足
        compliant_count = statistic_info.get("compliant") or "N/A"
        # 已删除
        deleted_count = statistic_info.get("deleted") or "N/A"
        # # 其他
        # other_count = statistic_info.get("other") or "N/A"

        return [
            self.__create_stat_card("任务数", "/plugin_icon/seed.png", str(total_count)),
            self.__create_stat_card("进行中", "/plugin_icon/upload.png", str(in_progress_count)),
            self.__create_stat_card("已满足", "/plugin_icon/Overleaf_A.png", str(compliant_count)),
            self.__create_stat_card("已删除", "/plugin_icon/delete.png", str(deleted_count))
        ]

    @staticmethod
    def __create_stat_card(title: str, icon_path: str, count: str):
        """
        创建一个统计卡片组件（2026-09-17 统一界面标准：图标方块 + 半透明色块 + 大号数值）

        icon_path 仍按原调用传入，仅用于取主题色/图标，不再渲染静态 VImg。
        """
        style_map = {
            "seed": ("mdi-file-multiple-outline", "#6366f1"),
            "upload": ("mdi-upload-network-outline", "#3b82f6"),
            "Overleaf_A": ("mdi-check-circle-outline", "#10b981"),
            "delete": ("mdi-delete-outline", "#f59e0b"),
        }
        key = str(icon_path).rsplit("/", 1)[-1].rsplit(".", 1)[0]
        icon, color = style_map.get(key, ("mdi-chart-box-outline", "#8b5cf6"))
        hex_color = color.lstrip("#")
        rgba = (f"rgba({int(hex_color[0:2], 16)},{int(hex_color[2:4], 16)},"
                f"{int(hex_color[4:6], 16)},")
        return {
            'component': 'VCol',
            'props': {
                'cols': 12,
                'md': 3,
                'sm': 6,
            },
            'content': [
                {
                    'component': 'div',
                    'props': {
                        'class': 'd-flex align-center ga-3 h-100 pa-3',
                        'style': (f"background: {rgba}0.08); border: 1px solid {rgba}0.22); "
                                  f"border-radius: 12px;"),
                    },
                    'content': [
                        {
                            'component': 'div',
                            'props': {
                                'class': 'd-flex align-center justify-center flex-shrink-0',
                                'style': (f"width: 40px; height: 40px; border-radius: 12px; "
                                          f"background: {rgba}0.14);"),
                            },
                            'content': [
                                {
                                    'component': 'VIcon',
                                    'props': {'size': 22, 'style': f"color: {color};"},
                                    'text': icon,
                                }
                            ],
                        },
                        {
                            'component': 'div',
                            'content': [
                                {
                                    'component': 'div',
                                    'props': {'class': 'text-h5 font-weight-black',
                                              'style': 'line-height: 1.1;'},
                                    'text': str(count),
                                },
                                {
                                    'component': 'div',
                                    'props': {'class': 'text-body-2 font-weight-medium'},
                                    'text': title,
                                },
                            ],
                        },
                    ],
                }
            ],
        }

    def __build_hero_card(self) -> dict:
        """概览头部卡（2026-09-17 统一界面标准；仅展示层，不读不改任何判定数据）。"""
        statistic_info = self.__get_data(key="statistic") or {}
        total_count = statistic_info.get("total_count") or 0

        def _chip(text: str, icon: str, color: str) -> dict:
            return {
                'component': 'VChip',
                'props': {'size': 'small', 'variant': 'tonal', 'color': color},
                'content': [
                    {'component': 'VIcon', 'props': {'size': 14, 'class': 'mr-1'}, 'text': icon},
                    {'component': 'span', 'text': str(text)},
                ],
            }

        return {
            'component': 'VCard',
            'props': {
                'variant': 'flat',
                'rounded': 'xl',
                'class': 'mb-4 overflow-hidden',
                'style': ('border: 1px solid rgba(128,128,128,0.18); position: relative;'),
            },
            'content': [
                {
                    'component': 'div',
                    'props': {
                        'class': 'd-none d-sm-flex',
                        'style': ('position: absolute; width: 180px; height: 180px; border-radius: 50%; '
                                  'top: -70px; left: -50px; background: rgba(99,102,241,0.08);'),
                    },
                },
                {
                    'component': 'div',
                    'props': {
                        'class': 'd-none d-sm-flex',
                        'style': ('position: absolute; width: 220px; height: 220px; border-radius: 50%; '
                                  'bottom: -120px; right: -60px; background: rgba(16,185,129,0.07);'),
                    },
                },
                {
                    'component': 'div',
                    'props': {'class': 'pa-4', 'style': 'position: relative;'},
                    'content': [
                        {
                            'component': 'div',
                            'props': {'class': 'd-flex align-center ga-3'},
                            'content': [
                                {
                                    'component': 'div',
                                    'props': {
                                        'class': 'd-flex align-center justify-center flex-shrink-0',
                                        'style': ('width: 48px; height: 48px; border-radius: 12px; '
                                                  'background: rgba(99,102,241,0.14);'),
                                    },
                                    'content': [{
                                        'component': 'VIcon',
                                        'props': {'size': 26, 'style': 'color: #6366f1;'},
                                        'text': 'mdi-shield-star-outline',
                                    }],
                                },
                                {
                                    'component': 'div',
                                    'content': [
                                        {
                                            'component': 'div',
                                            'props': {'class': 'text-h6 font-weight-bold'},
                                            'text': 'H&R 助手',
                                        },
                                        {
                                            'component': 'div',
                                            'props': {'class': 'text-caption text-medium-emphasis'},
                                            'text': '跟踪 H&R 种子的做种时间与上传量，未达标到期提醒；支持多下载器与转移做种',
                                        },
                                    ],
                                },
                            ],
                        },
                        {'component': 'VDivider', 'props': {'class': 'my-3'}},
                        {
                            'component': 'div',
                            'props': {'class': 'd-flex flex-wrap ga-2'},
                            'content': [
                                _chip(f"任务数 {total_count}", 'mdi-format-list-numbered', 'primary'),
                                _chip('订阅超时收容 开启' if self._relocate_enabled else '订阅超时收容 关闭',
                                      'mdi-folder-move-outline',
                                      'warning' if self._relocate_enabled else 'secondary'),
                                _chip(f"收容门槛 {self._relocate_after_hours} 小时", 'mdi-timer-sand', 'info'),
                                _chip(f"收容目录 {self._relocate_dir or '未设置'}",
                                      'mdi-folder-outline', 'success' if self._relocate_dir else 'secondary'),
                            ],
                        },
                    ],
                },
            ],
        }

    def __build_footer(self) -> dict:
        """底部口径说明块（2026-09-17 统一界面标准）。"""
        lines = [
            "判定口径",
            "· 标签名 H&R；qb 与 tr 都按标签纳入管理（收容统一由订阅助手Q负责）。",
            "· 做种时长以站点配置值为准：命中站点名单时覆盖任务记录里的历史值，避免沿用创建时的旧快照。",
            "· 同一 hash 存在于多个下载器时，按做种时间最长的副本统计，不重复累加。",
            "· 某 hash 在记录所属下载器消失但出现在其它下载器 → 判为已转移并补写 H&R 标签。",
            "· 某下载器本轮取不到种子 → 跳过它的删除判定，避免瞬断误报。",
        ]
        return {
            'component': 'div',
            'props': {
                'class': 'd-flex ga-3 pa-3 mt-1',
                'style': 'background: rgba(139,92,246,0.08); border-radius: 12px;',
            },
            'content': [
                {
                    'component': 'VIcon',
                    'props': {'size': 'small', 'class': 'mt-1', 'style': 'color: #8b5cf6;'},
                    'text': 'mdi-information-outline',
                },
                {
                    'component': 'div',
                    'props': {'class': 'text-caption', 'style': 'line-height: 1.7;'},
                    'content': [{'component': 'div', 'props': {'class': 'font-weight-bold'},
                                 'text': lines[0]}]
                               + [{'component': 'div', 'text': line} for line in lines[1:]],
                },
            ],
        }

    def get_service(self) -> List[Dict[str, Any]]:
        """
        注册插件公共服务
        [{
            "id": "服务ID",
            "name": "服务名称",
            "trigger": "触发器：cron/interval/date/CronTrigger.from_crontab()",
            "func": self.xxx,
            "kwargs": {} # 定时器参数
        }]
        """
        if not self._hnr_config:
            return []

        services = []

        if self._hnr_config.enabled:

            services.append({
                "id": f"{self.__class__.__name__}Check",
                "name": f"{self.plugin_name}检查服务",
                "trigger": "interval",
                "func": self.check,
                "kwargs": {"minutes": self._hnr_config.check_period}
            })

            if self._relocate_enabled and self._relocate_dir:
                services.append({
                    "id": f"{self.__class__.__name__}Relocate",
                    "name": f"{self.plugin_name}收容检查",
                    "trigger": "interval",
                    "func": self.__relocate_check,
                    "kwargs": {"minutes": 10}
                })

            if getattr(self._hnr_config, "hr_auto_scan", True):
                services.append({
                    "id": f"{self.__class__.__name__}HrScan",
                    "name": f"{self.plugin_name}站点时长刷新",
                    "trigger": CronTrigger.from_crontab("40 5 * * *"),
                    "func": self.run_hr_hours_scan,
                })

            if self._hnr_config.auto_monitor:
                # 每天执行4次，随机在8点~23点之间执行
                triggers = TimeHelper.random_even_scheduler(num_executions=4,
                                                            begin_hour=8,
                                                            end_hour=23)
                for trigger in triggers:
                    services.append({
                        "id": f"{self.__class__.__name__}|Monitor|{trigger.hour}:{trigger.minute}",
                        "name": f"{self.plugin_name}监控服务",
                        "trigger": "cron",
                        "func": self.auto_monitor,
                        "kwargs": {
                            "hour": trigger.hour,
                            "minute": trigger.minute
                        }
                    })

        return services

    def stop_service(self):
        """
        退出插件
        """
        try:
            if self._scheduler:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._event.set()
                    self._scheduler.shutdown()
                    self._event.clear()
                self._scheduler = None
        except Exception as e:
            print(str(e))

    # region Check

    def check(self):
        """
        检查服务：遍历所有已配置的下载器，同步种子状态、识别转移做种并更新H&R状态
        """
        if not self._hnr_config or not self._hnr_config.get_downloaders():
            logger.warning("尚未配置下载器，跳过本轮检查")
            return

        torrent_helper = self.torrent_helper
        if not torrent_helper:
            return

        with lock:
            logger.info("开始检查H&R下载任务 ...")
            torrent_tasks = self.__get_and_parse_data(key="torrents", model=TorrentTask)
            histories = self.__get_and_parse_data(key="downloads", model=TorrentHistory)

            contexts = self.__get_contexts()
            if not contexts:
                logger.warning("没有可用的下载器，本轮检查跳过（不做任何删除判定）")
                return

            # 逐个下载器获取种子：hash -> 所在下载器、各下载器种子明细
            presence: Dict[str, str] = {}
            seeding_by_downloader: Dict[str, Dict[str, Any]] = {}
            torrents_by_downloader: Dict[str, Dict[str, Any]] = {}
            unavailable_downloaders = set()

            for name, context in contexts.items():
                seeding_torrents = context.torrent_helper.get_torrents()
                if seeding_torrents is None:
                    # 下载器本轮不可用：跳过，且该下载器上的种子不参与“种子消失”判定
                    unavailable_downloaders.add(name)
                    logger.warning(f"下载器 {name} 获取种子失败，本轮跳过该下载器的删除判定")
                    continue
                seeding_dict = {
                    context.torrent_helper.get_torrent_hashes(torrents=torrent): torrent
                    for torrent in seeding_torrents}
                seeding_by_downloader[name] = seeding_dict
                torrents_by_downloader[name] = seeding_dict
                for torrent_hash in seeding_dict:
                    existing = presence.get(torrent_hash)
                    if not existing:
                        presence[torrent_hash] = name
                        continue
                    # 同一份种子同时存在于多个下载器（自动转移做种 / 辅种）时，
                    # 优先保留 H&R 记录里登记的那一份，避免把「同一种子多副本」
                    # 误判成「转移做种」而重复累计做种数据
                    record = torrent_tasks.get(torrent_hash)
                    if record and record.downloader and name == record.downloader:
                        presence[torrent_hash] = name
                logger.info(f"下载器 {name} 共有 {len(seeding_dict)} 个种子参与H&R检查")

            # 先识别下载器之间的转移做种并标记确实被删除的种子（同时为转移后的种子补写H&R标签）
            self.__sync_presence_and_transfer(torrent_tasks=torrent_tasks,
                                              presence=presence,
                                              unavailable_downloaders=unavailable_downloaders)

            # 再检查种子标签变更情况（qBittorrent tags / Transmission labels 均支持）
            for name, context in contexts.items():
                if name not in seeding_by_downloader:
                    continue
                self.__update_seeding_tasks_based_on_tags(context=context,
                                                          torrent_tasks=torrent_tasks,
                                                          histories=histories,
                                                          seeding_torrents_dict=seeding_by_downloader[name])

            # 站点补标：遍历所有种子，对来自 H&R 站点但没有标签的种子自动补打标签并加入管理
            self.__scan_and_tag_untagged_hr_seeds(
                contexts=contexts,
                torrent_tasks=torrent_tasks,
                histories=histories,
                seeding_by_downloader=seeding_by_downloader,
            )

            # 打标检测：对在管且未满足的 H&R 任务补写 H&R 标签，避免标签丢失导致其它插件误删
            for torrent_task in list(torrent_tasks.values()):
                if torrent_task.deleted or not torrent_task.hit_and_run:
                    continue
                if torrent_task.hr_status == HNRStatus.COMPLIANT:
                    continue
                try:
                    self.__update_hit_and_run_tag(torrent_task=torrent_task, add=True)
                except Exception as err:
                    logger.debug(f"H&R 标签补写失败：{err}")

            torrent_check_hashes = list(torrent_tasks.keys())
            if not torrent_tasks or not torrent_check_hashes:
                logger.info("没有需要检查的H&R下载任务")
                return

            logger.info(f"共有 {len(torrent_check_hashes)} 个任务正在H&R，开始检查任务状态")

            # 先更新H&R任务的最新状态，上下传，分享率，做种时间等（跨下载器累计）
            self.__update_torrent_tasks_state(torrent_tasks=torrent_tasks,
                                              presence=presence,
                                              torrents_by_downloader=torrents_by_downloader,
                                              contexts=contexts)

            # 更新H&R状态
            for torrent_task in torrent_tasks.values():
                try:
                    self.__update_hr_status(torrent_task=torrent_task)
                except Exception as e:
                    logger.error(f"更新H&R下载任务状态过程中出现异常，{e}")

            # 清理数据
            self.__auto_cleanup(torrent_tasks=torrent_tasks)

            # 更新统计数据
            self.__update_and_save_statistic_info(torrent_tasks)

            # 更新H&R任务
            self.__save_torrent_task(key="torrents", torrent_tasks=torrent_tasks)

            logger.info("H&R下载任务检查完成")

    def __auto_cleanup(self, torrent_tasks: Dict[str, TorrentTask]) -> None:
        """
        自动清理满足以下条件的任务
        1. 任务满足 H&R 要求且超过配置的保留天数
        2. 任务已被标记为删除且超过配置的保留天数
        3. 没有明确 H&R 满足时间的历史数据
        4. 没有明确删除时间的历史数据
        """
        if self._hnr_config.auto_cleanup_days <= 0:
            logger.info("自动清理记录天数小于等于0，取消自动清理")
            return

        current_time = time.time()
        cleanup_threshold_seconds = self._hnr_config.auto_cleanup_days * 86400  # 将天数转换为秒数

        # 用于标记需要清理的任务，避免重复清理
        tasks_to_remove = set()

        for task_id, torrent_task in torrent_tasks.items():
            # 场景 1: 检查任务是否满足 H&R 要求且超出保留天数
            if (
                    torrent_task.hr_status == HNRStatus.COMPLIANT
                    and torrent_task.hr_met_time
                    and current_time - torrent_task.hr_met_time > cleanup_threshold_seconds
            ):
                self.__log_torrent_hr_status(torrent_task=torrent_task,
                                             status_description="任务满足H&R要求且超出保留天数，已清理")
                tasks_to_remove.add(task_id)
                continue

            # 场景 2: 检查没有明确 H&R 满足时间的历史数据
            if (
                    torrent_task.hr_status == HNRStatus.COMPLIANT
                    and not torrent_task.hr_met_time
            ):
                self.__log_torrent_hr_status(torrent_task=torrent_task,
                                             status_description="满足H&R要求的历史数据，已清理")
                tasks_to_remove.add(task_id)
                continue

            # 场景 3: 检查任务是否已被标记为删除且超出保留天数
            if (
                    torrent_task.deleted
                    and torrent_task.deleted_time
                    and current_time - torrent_task.deleted_time > cleanup_threshold_seconds
            ):
                self.__log_torrent_hr_status(torrent_task=torrent_task,
                                             status_description="任务已删除并超出保留天数，已清理")
                tasks_to_remove.add(task_id)
                continue

            # 场景 4: 检查没有明确删除时间的历史数据
            if torrent_task.deleted and not torrent_task.deleted_time:
                self.__log_torrent_hr_status(torrent_task=torrent_task,
                                             status_description="已删除的历史数据，已清理")
                tasks_to_remove.add(task_id)

        # 执行清理符合条件的任务
        for task_id in tasks_to_remove:
            if task_id in torrent_tasks:
                del torrent_tasks[task_id]

    def __update_torrent_tasks_state(self,
                                     torrent_tasks: Dict[str, TorrentTask],
                                     presence: Dict[str, str],
                                     torrents_by_downloader: Dict[str, Dict[str, Any]],
                                     contexts: Dict[str, DownloaderContext]) -> None:
        """
        更新H&R任务的最新状态（上下传、分享率、做种时间），并跨下载器累计做种数据

        :param torrent_tasks: H&R 任务记录（hash -> TorrentTask）
        :param presence: 本轮所有可用下载器中的种子 hash -> 所在下载器名称
        :param torrents_by_downloader: 下载器名 -> 该下载器中 hash -> 种子对象
        :param contexts: 下载器名 -> DownloaderContext
        """
        for torrent_hash, torrent_task in torrent_tasks.items():
            # 已删除的任务不再更新状态
            if torrent_task.deleted:
                continue

            # 同一份种子可能同时存在于多个下载器（自动转移做种 / 辅种）：
            # 记录里的 downloader 只是其中一份副本，真正累计的做种数据可能在另一份上
            # （典型：qb-下载 是后来重新添加的未完成副本，tr 里那份已完成并持续做种）。
            # 若只读首个命中的副本，会把已累计的做种时间读成 0，H&R 被误判为未达标，
            # 种子被删除后还会误报「需要做种」。因此这里遍历全部副本，取做种时间最长的那份。
            best_name = None
            best_info = None
            best_seeding = -1.0
            for name, seeding_dict in (torrents_by_downloader or {}).items():
                torrent = (seeding_dict or {}).get(torrent_hash)
                if not torrent:
                    continue
                context = contexts.get(name)
                if not context:
                    continue
                try:
                    info = context.torrent_helper.get_torrent_info(torrent=torrent)
                except Exception as e:
                    logger.debug(f"读取种子状态失败：{name} / {torrent_hash}：{e}")
                    continue
                seeding = float(info.get("seeding_time", 0) or 0)
                if seeding > best_seeding:
                    best_name, best_info, best_seeding = name, info, seeding
            if best_info is None:
                continue
            if best_name and torrent_task.downloader and best_name != torrent_task.downloader:
                logger.debug(f"H&R 任务 {torrent_task.identifier} 在 {best_name} 的副本做种时间更长，本轮按该副本统计")
            torrent_info = best_info

            # 更新上传量、下载量、做种时间：叠加转移到其它下载器前的累计值
            seeding_time_offset = torrent_task.seeding_time_offset or 0.0
            uploaded_offset = torrent_task.uploaded_offset or 0.0
            downloaded_offset = torrent_task.downloaded_offset or 0.0

            torrent_task.seeding_time = seeding_time_offset + (torrent_info.get("seeding_time", 0) or 0)
            torrent_task.uploaded = uploaded_offset + (torrent_info.get("uploaded", 0) or 0)
            torrent_task.downloaded = downloaded_offset + (torrent_info.get("downloaded", 0) or 0)
            if torrent_task.downloaded:
                torrent_task.ratio = torrent_task.uploaded / torrent_task.downloaded
            else:
                torrent_task.ratio = torrent_info.get("ratio", 0.0) or 0.0

    def __update_seeding_tasks_based_on_tags(self, context: DownloaderContext,
                                             torrent_tasks: Dict[str, TorrentTask],
                                             histories: Dict[str, TorrentHistory],
                                             seeding_torrents_dict: Dict[str, Any]):
        """
        根据种子标签同步H&R记录：qBittorrent（tags）与 Transmission（labels）均支持标签
        """
        # 初始化汇总信息
        added_tasks = []
        reset_tasks = []
        removed_tasks = []
        # 基于 seeding_torrents_dict 的信息更新或添加到 torrent_tasks
        for torrent_hash, torrent in seeding_torrents_dict.items():
            tags = context.torrent_helper.get_torrent_tags(torrent=torrent)
            # 判断是否包含H&R标签
            if self._hnr_config.hit_and_run_tag in tags:
                # 如果包含H&R标签又不在H&R任务中，则需要加入管理
                if torrent_hash not in torrent_tasks:
                    torrent_task = self.__convert_torrent_info_to_task(context=context,
                                                                       torrent=torrent,
                                                                       histories=histories, hr_source="tag")
                    if not torrent_task:
                        continue
                    torrent_task.downloader = context.name
                    torrent_tasks[torrent_hash] = torrent_task
                    added_tasks.append(torrent_task)
                    logger.info(f"站点 {torrent_task.site_name}，"
                                f"H&R种子任务加入：{torrent_task.identifier}")
                # 包含H&R标签又在H&R任务中，这里额外处理一个特殊逻辑，就是种子在H&R任务中可能被标记删除但实际上又还在下载器中，这里进行重置
                else:
                    torrent_task = torrent_tasks[torrent_hash]
                    if torrent_task.deleted:
                        torrent_task.deleted = False
                        torrent_task.downloader = context.name
                        reset_tasks.append(torrent_task)
                        logger.info(
                            f"站点 {torrent_task.site_name}，在下载器中找到已标记删除的H&R任务对应的种子信息，"
                            f"更新H&R任务状态为正常：{torrent_task.identifier}")
            else:
                # 不包含H&R标签但又在H&R任务中，则移除管理
                if torrent_hash in torrent_tasks:
                    torrent_task = torrent_tasks[torrent_hash]
                    if torrent_task.hr_status == HNRStatus.COMPLIANT:
                        continue
                    torrent_task = torrent_tasks.pop(torrent_hash)
                    removed_tasks.append(torrent_task)
                    logger.info(f"站点 {torrent_task.site_name}，"
                                f"H&R种子任务移除：{torrent_task.identifier}")

        is_modified = False
        # 发送汇总消息
        if added_tasks:
            is_modified = True
            self.__log_and_send_torrent_task_update_message(title="【H&R种子任务加入】", status="纳入H&R管理",
                                                            reason="H&R标签添加", torrent_tasks=added_tasks)
        if removed_tasks:
            is_modified = True
            self.__log_and_send_torrent_task_update_message(title="【H&R种子任务移除】", status="移除H&R管理",
                                                            reason="H&R标签移除", torrent_tasks=removed_tasks)
        if reset_tasks:
            is_modified = True
            self.__log_and_send_torrent_task_update_message(title="【H&R任务状态更新】", status="更新H&R状态为正常",
                                                            reason="在下载器中找到已标记删除的H&R任务对应的种子信息",
                                                            torrent_tasks=reset_tasks)
        if is_modified:
            self.__save_torrent_task(key="torrents", torrent_tasks=torrent_tasks)

    def __scan_and_tag_untagged_hr_seeds(self,
                                         contexts: Dict[str, DownloaderContext],
                                         torrent_tasks: Dict[str, TorrentTask],
                                         histories: Dict[str, TorrentHistory],
                                         seeding_by_downloader: Dict[str, Dict[str, Any]]):
        """遍历所有下载器的种子，对来自「全站H&R站点」但没有 H&R 标签的种子自动补打标签并加入管理。

        解决收容移动/新下载但未触发 DownloadAdded 事件的种子遗漏问题。

        仅对「全站H&R站点」名单（如 52pt、1PTBA）生效：「站点H&R时长」只表示该站做种时长，
        库非、彩虹岛、CARPT 等只有部分种子计 H&R 的站点按站点一刀切补标会把普通种子误标为 H&R。
        """
        hr_sites = self.__parse_site_names(getattr(self._hnr_config, "full_hr_sites", ""))
        if not hr_sites:
            return

        added_count = 0
        for name, context in contexts.items():
            if name not in seeding_by_downloader:
                continue
            seeding_dict = seeding_by_downloader[name]
            for torrent_hash, torrent in seeding_dict.items():
                # 已在管理中的跳过
                if torrent_hash in torrent_tasks:
                    continue
                # 已有 H&R 标签的会由 __update_seeding_tasks_based_on_tags 处理，跳过
                tags = context.torrent_helper.get_torrent_tags(torrent=torrent)
                if self._hnr_config.hit_and_run_tag in tags:
                    continue
                # 尝试获取站点信息
                torrent_task = self.__convert_torrent_info_to_task(
                    context=context, torrent=torrent, histories=histories,
                    hr_source="site")
                if not torrent_task or not torrent_task.site_name:
                    continue
                # 检查站点是否在 H&R 站点名单中
                if torrent_task.site_name not in hr_sites:
                    continue
                # 是 H&R 站点但没有标签，补打标签并加入管理
                torrent_task.downloader = context.name
                torrent_tasks[torrent_hash] = torrent_task
                added_count += 1
                logger.info(f"站点 {torrent_task.site_name}，H&R 站点种子补标加入：{torrent_task.identifier}")
                try:
                    self.__update_hit_and_run_tag(torrent_task=torrent_task, add=True)
                except Exception as err:
                    logger.warning(f"H&R 站点种子补标失败：{torrent_hash} - {err}")

        if added_count:
            logger.info(f"H&R 站点补标完成，本轮新增 {added_count} 个种子加入 H&R 管理")
            self.__save_torrent_task(key="torrents", torrent_tasks=torrent_tasks)

    def __sync_presence_and_transfer(self, torrent_tasks: Dict[str, TorrentTask],
                                     presence: Dict[str, str],
                                     unavailable_downloaders: set) -> None:
        """
        识别下载器之间的转移做种，并标记在所有可用下载器中都已消失的种子为已删除

        :param torrent_tasks: H&R 任务记录（hash -> TorrentTask）
        :param presence: 本轮所有可用下载器中的种子 hash -> 所在下载器名称
        :param unavailable_downloaders: 本轮获取失败的下载器，其上的种子不参与删除判定
        """
        transferred_tasks: List[TorrentTask] = []
        deleted_tasks: List[TorrentTask] = []
        notified = self.__get_notified()
        notified_changed = False

        for torrent_hash, torrent_task in torrent_tasks.items():
            # 已标记删除的任务不再重复判定
            if torrent_task.deleted:
                continue

            current_downloader = presence.get(torrent_hash)
            if current_downloader:
                if not torrent_task.downloader:
                    # 历史记录缺少下载器信息：直接绑定，不做累计
                    torrent_task.downloader = current_downloader
                elif torrent_task.downloader != current_downloader:
                    # 同一 hash 出现在另一个下载器：判定为转移做种，累计此前的做种数据
                    self.__accumulate_transfer(torrent_task=torrent_task,
                                               target_downloader=current_downloader)
                    transferred_tasks.append(torrent_task)
                # 种子重新出现：清除删除通知去重标记，下次消失时可再次通知
                if torrent_hash in notified:
                    notified.pop(torrent_hash, None)
                    notified_changed = True
                continue

            # 本轮没有下载器包含该种子：若其所属下载器未成功获取，则本轮不做删除判定
            if torrent_task.downloader and torrent_task.downloader in unavailable_downloaders:
                logger.info(f"下载器 {torrent_task.downloader} 本轮不可用，"
                            f"暂不判定种子 {torrent_task.identifier} 是否被删除")
                continue

            # 所有可用下载器中都不存在该种子，判定为已删除
            torrent_task.deleted = True
            torrent_task.deleted_time = time.time()
            if torrent_hash not in notified:
                # 只在首次判定删除时记录日志并通知，避免每轮重复推送
                notified[torrent_hash] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                notified_changed = True
                self.__log_torrent_hr_status(torrent_task=torrent_task, status_description="已删除")
                deleted_tasks.append(torrent_task)
            else:
                logger.debug(f"H&R 任务 {torrent_task.identifier} 仍处于已删除状态，跳过重复通知")

        if notified_changed:
            self.__save_notified(notified)

        if transferred_tasks:
            self.__log_and_send_torrent_task_update_message(
                title="【H&R种子任务已转移】",
                status="转移到其它下载器继续做种",
                reason="在其它下载器中找到相同种子的做种任务",
                torrent_tasks=transferred_tasks)

        for torrent_task in deleted_tasks:
            # 如果种子H&R状态不是已满足&无限制，则推送警告消息
            warning = True if torrent_task.hr_status not in [HNRStatus.COMPLIANT, HNRStatus.UNRESTRICTED] else False
            self.__send_hr_message(torrent_task=torrent_task, title="【H&R种子任务已删除】", warn=warning)

    def __get_notified(self) -> Dict[str, str]:
        """读取已发出过通知的任务集合，用于避免重复推送。"""
        return self.get_data("notified") or {}

    def __save_notified(self, notified: Dict[str, str]) -> None:
        """保存已通知集合，最多保留最近 500 条。"""
        if len(notified) > 500:
            items = sorted(notified.items(), key=lambda item: str(item[1]), reverse=True)[:500]
            notified = dict(items)
        self.save_data("notified", notified)

    def __accumulate_transfer(self, torrent_task: TorrentTask, target_downloader: str) -> None:
        """
        种子转移到另一个下载器：把当前下载器已累计的做种数据并入偏移量，并更新所属下载器

        :param torrent_task: 发生转移的 H&R 任务
        :param target_downloader: 目标下载器名称
        """
        provided_seeding_time = max((torrent_task.seeding_time or 0) - (torrent_task.seeding_time_offset or 0), 0.0)
        provided_uploaded = max((torrent_task.uploaded or 0) - (torrent_task.uploaded_offset or 0), 0.0)
        provided_downloaded = max((torrent_task.downloaded or 0) - (torrent_task.downloaded_offset or 0), 0.0)

        torrent_task.seeding_time_offset = (torrent_task.seeding_time_offset or 0.0) + provided_seeding_time
        torrent_task.uploaded_offset = (torrent_task.uploaded_offset or 0.0) + provided_uploaded
        torrent_task.downloaded_offset = (torrent_task.downloaded_offset or 0.0) + provided_downloaded
        torrent_task.downloader = target_downloader

        # 目标下载器若没有 H&R 标签则补写，避免下一轮标签同步把仍在跟踪的任务移出管理
        if torrent_task.hit_and_run and torrent_task.hr_status != HNRStatus.COMPLIANT:
            self.__update_hit_and_run_tag(torrent_task=torrent_task, add=True)

        logger.info(f"站点 {torrent_task.site_name}，H&R种子任务转移到下载器 {target_downloader}："
                    f"{torrent_task.identifier}，此前累计做种 "
                    f"{FormatHelper.format_hour(torrent_task.seeding_time_offset)} 小时")

    # ── 站点 H&R 时长 ─────────────────────────────────────────

    @staticmethod
    def __parse_site_hours(text: Any) -> Dict[str, float]:
        """解析「站点名:小时」文本为字典。"""
        result: Dict[str, float] = {}
        for item in str(text or "").replace("；", ",").replace(";", ",").replace("\n", ",").split(","):
            item = item.strip()
            if not item or ":" not in item:
                continue
            name, _, value = item.rpartition(":")
            try:
                result[name.strip()] = float(value.strip())
            except Exception:
                continue
        return result

    @staticmethod
    def __parse_site_names(text: Any) -> set:
        """解析站点名单（逗号/换行分隔），兼容写成「站点名:小时」的条目。"""
        names = set()
        for item in str(text or "").replace("；", ",").replace(";", ",").replace("\n", ",").split(","):
            item = item.strip()
            if not item:
                continue
            name = item.rpartition(":")[0].strip() if ":" in item else item
            if name:
                names.add(name)
        return names

    def run_hr_hours_scan(self) -> None:
        """抓取各站 H&R 做种时长并合并进「站点H&R时长」配置。

        合并规则：抓到的值大于等于旧值时更新；比旧值更小时保留旧值并记日志，
        避免抓取误差导致 H&R 判定提前。
        """
        if not self._hnr_config or not getattr(self._hnr_config, "hr_auto_scan", True):
            return
        try:
            from .hr_hours import SiteHrHoursScanner

            found = SiteHrHoursScanner().scan()
        except Exception as err:
            logger.error(f"站点 H&R 时长自动刷新失败：{err}")
            return
        if not found:
            logger.info("站点 H&R 时长自动刷新：本轮未抓到任何站点时长")
            return
        current = self.__parse_site_hours(getattr(self._hnr_config, "site_hr_hours", ""))
        updated = dict(current)
        kept = []
        for name, hours in found.items():
            old = current.get(name)
            if old and hours < old:
                kept.append(f"{name}(保留 {old:g}，抓到 {hours:g})")
                continue
            updated[name] = hours
        merged = ",".join(f"{name}:{hours:g}" for name, hours in updated.items())
        self._hnr_config.site_hr_hours = merged
        self.__update_config()
        logger.info(f"站点 H&R 时长自动刷新：抓到 {len(found)} 个站点，写入配置 {len(updated)} 个"
                    f"{('；保留旧值 ' + '、'.join(kept)) if kept else ''}")

    # ── 订阅超时收容 ──────────────────────────────────────────

    def __register_relocate(self, torrent_hash: str, downloader: str, torrent_info: Any,
                            source: str) -> None:
        """登记订阅下载的种子，用于超时收容与到期删除。"""
        if not self._relocate_enabled or not torrent_hash or not downloader:
            return
        if not source.startswith("Subscribe|"):
            return
        records = self.__get_relocate_records()
        if torrent_hash in records:
            return
        records[torrent_hash] = {
            "hash": torrent_hash,
            "downloader": downloader,
            "title": getattr(torrent_info, "title", None) or "",
            "site": getattr(torrent_info, "site", None),
            "site_name": getattr(torrent_info, "site_name", None),
            "added_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "relocated_at": None,
            "deadline": None,
            "delete_files": self._relocate_delete_files,
        }
        self.__save_relocate_records(records)
        logger.info(f"订阅收容：登记订阅下载 {records[torrent_hash]['title'] or torrent_hash}"
                    f"（下载器 {downloader}）")
        # 订阅下载的种子立即打保护标签，避免被订阅助手的超时删种逻辑误删
        context = self.__get_context(downloader)
        if context:
            self.__ensure_protect_tag(context=context, torrent_hash=torrent_hash,
                                      title=records[torrent_hash]["title"])

    def __get_relocate_records(self) -> Dict[str, dict]:
        """读取订阅收容跟踪记录。"""
        return self.get_data("relocate") or {}

    def __save_relocate_records(self, records: Dict[str, dict]) -> None:
        """保存订阅收容跟踪记录。"""
        self.save_data("relocate", records)

    def __relocate_deadline(self, site_name: Optional[str], start_time: datetime) -> datetime:
        """计算收容种子的到期时间：优先用站点 H&R 时长，缺省用全局 H&R 时长。"""
        hours = None
        try:
            site_config = self.__get_site_config(site_name=site_name) if site_name else None
            required = getattr(site_config, "hr_seed_time", None) if site_config else None
            if required:
                hours = float(required)
        except Exception:
            hours = None
        if not hours:
            hours = float((self._hnr_config.hr_duration or 0)
                          + (self._hnr_config.additional_seed_time or 0)) or 168.0
        return start_time + timedelta(hours=hours)

    def __relocate_check(self) -> None:
        """定时检查订阅下载：超时未完成移入收容目录，收容到期后删除任务。"""
        if not self._relocate_enabled or not self._relocate_dir:
            return
        records = self.__get_relocate_records()
        if not records:
            return
        contexts = self.__get_contexts()
        if not contexts:
            logger.warning("订阅收容检查：没有可用下载器，本轮跳过")
            return
        now = datetime.now()
        changed = False
        for torrent_hash, record in list(records.items()):
            downloader = record.get("downloader")
            context = contexts.get(downloader)
            if not context:
                continue
            try:
                torrent = context.torrent_helper.get_torrents(torrent_hashes=torrent_hash)
            except Exception as err:
                logger.debug(f"订阅收容检查：读取种子失败 {torrent_hash} - {err}")
                continue
            if not torrent:
                logger.info(f"订阅收容检查：种子已不在下载器 {downloader}，移出跟踪 {torrent_hash}")
                records.pop(torrent_hash, None)
                changed = True
                continue
            info = context.torrent_helper.get_torrent_info(torrent=torrent) or {}
            total_size = info.get("total_size") or 0
            downloaded = info.get("downloaded") or 0
            if total_size and downloaded >= total_size:
                records.pop(torrent_hash, None)
                changed = True
                logger.info(f"订阅收容检查：{record.get('title') or torrent_hash} 已下载完成，移出收容跟踪")
                continue
            deadline = self.__parse_time_value(record.get("deadline"))
            if record.get("relocated_at") and deadline and now >= deadline:
                try:
                    context.instance.delete_torrents(ids=torrent_hash,
                                                     delete_file=bool(record.get("delete_files", True)))
                except Exception as err:
                    logger.error(f"订阅收容到期删除失败 {torrent_hash}：{err}")
                    continue
                logger.info(f"订阅收容到期：已删除 {record.get('title') or torrent_hash}"
                            f"（{downloader}，收容于 {record.get('relocated_at')}，"
                            f"到期 {record.get('deadline')}）")
                records.pop(torrent_hash, None)
                changed = True
                continue
            if not record.get("relocated_at"):
                added_at = self.__parse_time_value(record.get("added_at"))
                if not added_at:
                    continue
                elapsed_hours = (now - added_at).total_seconds() / 3600
                # 每轮补打保护标签（幂等），确保订阅助手始终跳过这些种子
                self.__ensure_protect_tag(context=context, torrent_hash=torrent_hash,
                                          title=record.get("title"))
                if elapsed_hours < self._relocate_after_hours:
                    continue
                if context.instance.set_torrent_location(hash_string=torrent_hash,
                                                         location=self._relocate_dir):
                    record["relocated_at"] = now.strftime("%Y-%m-%d %H:%M:%S")
                    record["deadline"] = self.__relocate_deadline(
                        record.get("site_name"), now).strftime("%Y-%m-%d %H:%M:%S")
                    self.__ensure_protect_tag(context=context, torrent_hash=torrent_hash,
                                              title=record.get("title"))
                    changed = True
                    logger.info(f"订阅收容：{record.get('title') or torrent_hash} 下载 "
                                f"{elapsed_hours:.1f} 小时仍未完成，已转入 {self._relocate_dir}，"
                                f"到期 {record['deadline']}")
                else:
                    logger.warning(f"订阅收容：移动 {torrent_hash} 到 {self._relocate_dir} 失败，下轮重试")
        if changed:
            self.__save_relocate_records(records)

    def __ensure_protect_tag(self, context: "DownloaderContext", torrent_hash: str,
                             title: Optional[str]) -> None:
        """为订阅种子补打保护标签（幂等），避免被其它清理逻辑删除。"""
        tag = self._relocate_tag
        if not tag:
            return
        try:
            torrent = context.torrent_helper.get_torrents(torrent_hashes=torrent_hash)
            if not torrent:
                return
            tags = context.torrent_helper.get_torrent_tags(torrent=torrent)
            if tag in tags:
                return
            tags.append(tag)
            context.torrent_helper.set_torrent_tag(torrent_hash=torrent_hash, tags=tags)
            logger.info(f"订阅收容：已为 {title or torrent_hash} 打保护标签 {tag}")
        except Exception as err:
            logger.warning(f"订阅收容：打保护标签失败 {torrent_hash} - {err}")

    @staticmethod
    def __parse_time_value(value: Any) -> Optional[datetime]:
        """解析记录中的时间字符串。"""
        if not value:
            return None
        try:
            return datetime.strptime(str(value), "%Y-%m-%d %H:%M:%S")
        except Exception:
            return None

    def __update_and_save_statistic_info(self, torrent_tasks: Dict[str, TorrentTask]):
        """
        更新并保存统计信息
        """
        total_count, pending_count, in_progress_count, compliant_count, deleted_count, other_count = 0, 0, 0, 0, 0, 0

        statistic_info = self.__get_data(key="statistic")
        archived_tasks = self.__get_and_parse_data(key="archived", model=TorrentTask)
        combined_tasks = {**torrent_tasks, **archived_tasks}

        for task in combined_tasks.values():
            if task.deleted:
                deleted_count += 1

            if task.hit_and_run:
                total_count += 1
                if task.hr_status == HNRStatus.PENDING:
                    pending_count += 1
                elif task.hr_status == HNRStatus.IN_PROGRESS:
                    in_progress_count += 1
                elif task.hr_status == HNRStatus.COMPLIANT:
                    compliant_count += 1
                else:
                    other_count += 1

        # 更新统计信息
        statistic_info.update({
            "total_count": total_count,
            "pending": pending_count,
            "in_progress": in_progress_count,
            "compliant": compliant_count,
            "deleted": deleted_count,
            "other": other_count
        })

        logger.info(f"H&R任务统计数据，总任务数：{total_count}，待确认：{pending_count}，"
                    f"进行中：{in_progress_count}，已满足：{compliant_count}，已删除：{deleted_count}，其他：{other_count}")

        self.__save_data(key="statistic", value=statistic_info)

    # endregion

    def auto_monitor(self):
        """
        监控服务（实验性）：在配置的随机时点额外执行一轮H&R检查
        """
        logger.info(f"{self.plugin_name} 自动监控触发，执行一轮额外检查")
        try:
            self.check()
        except Exception as e:
            logger.error(f"自动监控执行检查失败：{e}")

    @eventmanager.register(EventType.DownloadAdded)
    def handle_download_added_event(self, event: Event = None):
        """
        处理下载添加事件，支持普通下载和RSS订阅
        """
        if not self._hnr_config or not self._hnr_config.get_downloaders():
            return

        if not self.__validate_and_log_event(event, event_type_desc="下载任务"):
            return

        torrent_hash = event.event_data.get("hash")
        event_context: Context = event.event_data.get("context")
        downloader = event.event_data.get("downloader")
        if not downloader:
            logger.info("触发添加下载事件，但没有获取到下载器信息，跳过后续处理")
            return

        if downloader not in self._hnr_config.get_downloaders():
            logger.info(f"触发添加下载事件，但没有监听下载器 {downloader}，跳过后续处理")
            return

        downloader_context = self.__get_context(downloader)
        if not downloader_context:
            logger.warning(f"下载器 {downloader} 不可用，跳过本次下载事件处理")
            return

        if not torrent_hash or not event_context or not event_context.torrent_info:
            logger.info("没有获取到有效的种子任务信息，跳过处理")
            return

        torrent_info = event_context.torrent_info

        # 现阶段，由于获取下载来源涉及主程序大幅调整，暂时处理方案为，如果没有种子详情（页面详情）的，均认为是RSS订阅
        task_type = TaskType.NORMAL if torrent_info.description else TaskType.RSS_SUBSCRIBE
        # 订阅下载的种子登记到收容跟踪：下载超时仍未完成时移入收容目录
        self.__register_relocate(torrent_hash=torrent_hash, downloader=downloader,
                                 torrent_info=torrent_info,
                                 source=str(event.event_data.get("source") or ""))
        self.__process_event(torrent_hash=torrent_hash, torrent_data=torrent_info, task_type=task_type,
                             context=downloader_context)

    @eventmanager.register(EventType.PluginTriggered)
    def handle_brushflow_event(self, event: Event = None):
        """
        处理刷流下载任务事件
        """
        if not self._hnr_config or not self._hnr_config.get_downloaders():
            return

        if not self.__validate_and_log_event(event,
                                             event_type_desc="刷流下载任务",
                                             event_name="brushflow_download_added"):
            return

        torrent_hash = event.event_data.get("hash")
        torrent_data = event.event_data.get("data")
        downloader = event.event_data.get("downloader")
        if not downloader:
            logger.info("触发添加刷流下载事件，但没有获取到下载器信息，跳过后续处理")
            return

        if downloader not in self._hnr_config.get_downloaders():
            logger.info(f"触发添加刷流下载事件，但没有监听下载器 {downloader}，跳过后续处理")
            return

        downloader_context = self.__get_context(downloader)
        if not downloader_context:
            logger.warning(f"下载器 {downloader} 不可用，跳过本次刷流事件处理")
            return

        if not torrent_hash or not torrent_data:
            logger.info("没有获取到有效的种子任务信息，跳过处理")
            return

        self.__process_event(torrent_hash, torrent_data, TaskType.BRUSH, context=downloader_context)

    @staticmethod
    def __validate_and_log_event(event, event_type_desc: str, event_name: str = None):
        """
        验证事件是否有效并记录日志
        """
        if not event or not event.event_data:
            return False

        if event_name and event.event_data.get("event_name") != event_name:
            return False

        logger.info(f"触发{event_type_desc}事件: {event.event_type} | {event.event_data}")
        return True

    def __process_event(self, torrent_hash: str, torrent_data: Union[dict, TorrentInfo], task_type: TaskType,
                        context: DownloaderContext):
        """
        通用事件处理逻辑
        """
        with lock:
            if not torrent_hash or not torrent_data:
                logger.info("没有获取到有效的种子任务信息，跳过处理")
                return

            torrent = context.torrent_helper.get_torrents(torrent_hashes=torrent_hash)
            if not torrent:
                logger.warning(f"下载器中没有获取到 torrent_hash: {torrent_hash} 的种子信息，跳过处理")
                return

            # 保存种子下载记录
            self.__save_and_cleanup_downloads(torrent_hash=torrent_hash, torrent_data=torrent_data, task_type=task_type)
            # 处理种子任务
            self.__process_torrent_task(torrent_hash=torrent_hash, torrent_data=torrent_data,
                                        task_type=task_type, context=context)

    def __process_torrent_task(self, torrent_hash: str, torrent_data: Union[dict, TorrentInfo], task_type: TaskType,
                               context: DownloaderContext):
        """
        处理并保存种子任务
        """
        torrent_task = self.__create_torrent_task(torrent_hash=torrent_hash,
                                                  torrent_data=torrent_data,
                                                  task_type=task_type)
        # 记录种子当前所在下载器，标签与状态更新都以该下载器为准
        torrent_task.downloader = context.name

        if torrent_task.site not in self._hnr_config.sites:
            logger.info(f"站点 {torrent_task.site_name} 没有启用 H&R 管理，跳过处理")
            return

        self.__init_hr_status(torrent_task=torrent_task)

        if not torrent_task.hit_and_run:
            logger.info(f"站点 {torrent_task.site_name}，种子 {torrent_task.identifier} 没有命中H&R，跳过处理")
            return

        # 此处的 hit_and_run 直接来自下载时刻的站点标记（TorrentInfo.hit_and_run），属种子级确证
        torrent_task.hr_source = "download"

        self.__update_torrent_tasks(torrent_tasks=torrent_task)
        self.__set_hit_and_run_tag(torrent_task=torrent_task)

        self.__log_torrent_hr_status(torrent_task=torrent_task, status_description="已命中H&R")

        self.__send_hr_message(torrent_task=torrent_task, title="【H&R种子任务下载】")

    def __update_hr_status(self, torrent_task: TorrentTask):
        """
        更新H&R状态
        """
        if not torrent_task.hit_and_run:
            return

        if torrent_task.hr_status != HNRStatus.IN_PROGRESS:
            return

        site_config = self.__get_site_config(site_name=torrent_task.site_name)
        additional_seed_time = site_config.additional_seed_time or 0

        # 站点配置可能在任务创建后被修改（例如补充「站点H&R时长」），每轮同步为最新站点值，
        # 避免任务一直沿用创建时的历史快照，导致达标判定偏严或偏松
        if site_config.hr_duration and site_config.hr_duration != torrent_task.hr_duration:
            logger.info(f"站点 {torrent_task.site_name}，{torrent_task.identifier} "
                        f"更新所需做种时间："
                        f"{FormatHelper.format_hour(torrent_task.hr_duration or 0, 'hour')} → "
                        f"{FormatHelper.format_hour(site_config.hr_duration, 'hour')} 小时")
            torrent_task.hr_duration = site_config.hr_duration

        # 更新种子状态和记录日志
        meets_requirements = self.__meets_hr_requirements(
            torrent_task=torrent_task,
            additional_seed_time=additional_seed_time,
            required_ratio=torrent_task.hr_ratio
        )

        if meets_requirements:
            torrent_task.hr_status = HNRStatus.COMPLIANT
            torrent_task.hr_met_time = time.time()
            self.__remove_hit_and_run_tag(torrent_task)
            status_description = "已满足 H&R 要求"
            self.__send_hr_message(torrent_task=torrent_task, title="【H&R种子任务已完成】")
        else:
            # 比较当前时间与截止时间
            if time.time() > torrent_task.deadline_time:
                torrent_task.hr_status = HNRStatus.OVERDUE
                status_description = "已过期"
                self.__send_hr_message(torrent_task=torrent_task, title="【H&R种子任务已过期】", warn=True)
            elif torrent_task.deleted:
                torrent_task.hr_status = HNRStatus.NEEDS_SEEDING
                status_description = "需要做种"
                notified = self.__get_notified()
                notice_key = f"seed:{torrent_task.hash}"
                if notice_key not in notified:
                    notified[notice_key] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    self.__save_notified(notified)
                    self.__send_hr_message(torrent_task=torrent_task,
                                           title="【H&R种子任务需要做种】", warn=True)
            else:
                status_description = "仍未满足 H&R 要求"

        self.__log_torrent_hr_status(torrent_task=torrent_task, status_description=status_description)

    def __log_torrent_hr_status(self, torrent_task: TorrentTask, status_description: str):
        """
        记录H&R种子状态
        """
        site_config = self.__get_site_config(site_name=torrent_task.site_name)
        additional_seed_time = site_config.additional_seed_time or 0
        # 与达标判定保持一致：站点配置值优先，缺失时回退任务记录里的历史值
        required_seeding_time = ((site_config.hr_duration or torrent_task.hr_duration or 0)
                                 + additional_seed_time)

        logger.info(
            f"站点： {torrent_task.site_name}，"
            f"种子 {torrent_task.identifier} {status_description}，"
            f"H&R状态: {torrent_task.hr_status.to_chinese()}，"
            f"做种时间: {FormatHelper.format_hour(torrent_task.seeding_time)} 小时，"
            f"所需做种时间: {FormatHelper.format_hour(required_seeding_time, 'hour')} 小时，"
            f"所需分享率: {torrent_task.hr_ratio:.1f}，"
            f"判定依据: {torrent_task.hr_source_label or '未记录'}，"
            f"截止时间: {torrent_task.formatted_deadline()}")

    @staticmethod
    def __meets_hr_requirements(torrent_task: TorrentTask, additional_seed_time: float, required_ratio: float) -> bool:
        """
        检查是否满足做种时间和分享率要求
        """
        seeding_time_ok = (torrent_task.seeding_time is not None and torrent_task.hr_duration is not None and
                           torrent_task.seeding_time > (torrent_task.hr_duration + additional_seed_time) * 3600)
        ratio_ok = torrent_task.ratio is not None and torrent_task.ratio > required_ratio
        return seeding_time_ok or ratio_ok

    def __init_hr_status(self, torrent_task: TorrentTask):
        """
        初始化H&R状态
        """
        site_config = self.__get_site_config(site_name=torrent_task.site_name)

        # 如果站点已经激活全局H&R，则强制标识为H&R种子
        if site_config.hr_active:
            torrent_task.hit_and_run = True

        if torrent_task.hit_and_run:
            torrent_task.hr_ratio = site_config.hr_ratio
            torrent_task.hr_duration = site_config.hr_duration
            torrent_task.hr_deadline_days = site_config.hr_deadline_days
            torrent_task.hr_status = HNRStatus.IN_PROGRESS
        else:
            torrent_task.hr_status = HNRStatus.UNRESTRICTED

    def __save_torrent_task(self, key: str, torrent_tasks: Dict[str, TorrentTask]):
        """
        保存种子任务数据
        """
        if torrent_tasks is None:
            return

        values = {torrent_hash: torrent_task.to_dict() for torrent_hash, torrent_task in torrent_tasks.items()}

        # 一次性保存所有更新
        self.__save_data(key=key, value=values)

    def __update_torrent_tasks(self, torrent_tasks: Union[TorrentTask, List[TorrentTask]]):
        """
        更新单个或多个种子任务数据
        """
        if not torrent_tasks:
            return

        # 确保输入总是列表形式，方便统一处理
        if isinstance(torrent_tasks, TorrentTask):
            torrent_tasks = [torrent_tasks]

        existing_torrent_tasks: Dict[str, dict] = self.__get_data(key="torrents")

        # 使用字典解析和 update 方法批量更新数据
        updates = {task.hash: task.to_dict() for task in torrent_tasks}
        existing_torrent_tasks.update(updates)

        # 一次性保存所有更新
        self.__save_data(key="torrents", value=existing_torrent_tasks)

    def __update_hit_and_run_tag(self, torrent_task: TorrentTask, add: bool):
        """
        更新H&R标签
        :param torrent_task: 包含种子信息的 TorrentTask 实例
        :param add: 如果为 True，则添加 H&R 标签；否则移除 H&R 标签
        """
        if not torrent_task or not torrent_task.hash:
            return

        if not torrent_task.hit_and_run:
            return

        context = self.__get_context(torrent_task.downloader or "")
        if not context:
            logger.warning(f"下载器 {torrent_task.downloader} 不可用，跳过H&R标签更新")
            return

        torrent = context.torrent_helper.get_torrents(torrent_hashes=torrent_task.hash)
        if not torrent:
            logger.warning(f"下载器中没有获取到 torrent_hash: {torrent_task.hash} 的种子信息")
            return

        try:
            tags = context.torrent_helper.get_torrent_tags(torrent=torrent)
            hnr_tag = self._hnr_config.hit_and_run_tag
            if add:
                if hnr_tag not in tags:
                    tags.append(hnr_tag)
                    context.torrent_helper.set_torrent_tag(torrent_hash=torrent_task.hash, tags=tags)
            else:
                if hnr_tag in tags:
                    tags.remove(hnr_tag)
                    context.torrent_helper.remove_torrent_tag(torrent_hash=torrent_task.hash, tags=[hnr_tag])
        except Exception as e:
            action = "添加" if add else "移除"
            logger.error(f"{action}标签时出错：{str(e)}")

    def __set_hit_and_run_tag(self, torrent_task: TorrentTask):
        """
        设置H&R标签
        :param torrent_task: 包含种子信息的 TorrentTask 实例
        """
        self.__update_hit_and_run_tag(torrent_task, add=True)

    def __remove_hit_and_run_tag(self, torrent_task: TorrentTask):
        """
        移除H&R标签
        :param torrent_task: 包含种子信息的 TorrentTask 实例
        """
        self.__update_hit_and_run_tag(torrent_task, add=False)

    def __save_and_cleanup_downloads(self, torrent_hash: str, torrent_data: Union[dict, TorrentInfo],
                                     task_type: TaskType = TaskType.NORMAL) -> Optional[TorrentHistory]:
        """
        保存下载记录并清理30天前的记录
        """
        torrent_history = self.__create_torrent_history(torrent_hash=torrent_hash,
                                                        torrent_data=torrent_data,
                                                        task_type=task_type)

        downloads: Dict[str, dict] = self.__get_data(key="downloads")

        # 添加新的下载记录
        downloads[torrent_hash] = torrent_history.to_dict()

        # 获取当前时间和30天前的时间戳
        current_time = time.time()
        cutoff_time = current_time - 30 * 24 * 60 * 60

        # 清理7天以前的下载记录
        downloads = {key: value for key, value in downloads.items() if value.get("time", current_time) > cutoff_time}

        # 保存更新后的下载记录
        self.__save_data(key="downloads", value=downloads)

        return torrent_history

    @staticmethod
    def __create_torrent_instance(torrent_hash: str, torrent_data: Union[dict, TorrentInfo], cls,
                                  task_type: TaskType) -> Union[TorrentHistory, TorrentTask]:
        """创建种子实例"""
        if isinstance(torrent_data, TorrentInfo):
            result = cls.from_torrent_info(torrent_info=torrent_data)
        else:
            allowed_fields = {field.name for field in fields(TorrentInfo)}
            # 过滤数据，只保留 TorrentInfo 数据类中的字段
            filtered_data = {key: value for key, value in torrent_data.items() if key in allowed_fields}
            # 创建指定类的实例
            result = cls(**filtered_data)

        result.hash = torrent_hash
        result.task_type = task_type
        return result

    @staticmethod
    def __create_torrent_history(torrent_hash: str, torrent_data: Union[dict, TorrentInfo],
                                 task_type: TaskType) -> TorrentHistory:
        """创建种子信息"""
        return HitAndRunQ.__create_torrent_instance(torrent_hash, torrent_data, TorrentHistory, task_type)

    @staticmethod
    def __create_torrent_task(torrent_hash: str, torrent_data: Union[dict, TorrentInfo],
                              task_type: TaskType) -> TorrentTask:
        """创建种子任务"""
        return HitAndRunQ.__create_torrent_instance(torrent_hash, torrent_data, TorrentTask, task_type)

    def __convert_torrent_info_to_task(self, context: DownloaderContext, torrent: Any,
                                       histories: Dict[str, TorrentHistory],
                                       hr_source: str = "tag") -> Optional[TorrentTask]:
        """
        根据提供的 torrent 和历史数据将 torrent 信息转换成 torrent 任务

        :param hr_source: 本次认定 H&R 的依据（download/tag/site），只写入记录的 hr_source
                          字段，用于区分「站点侧确证」与「标签/站点名单推断」；不参与任何判定。
        """
        torrent_info = context.torrent_helper.get_torrent_info(torrent=torrent)
        torrent_hash = torrent_info.get("hash", "")
        if not torrent_hash:
            return None

        torrent_history = histories.get(torrent_hash)
        if torrent_history:
            torrent_task = TorrentTask.parse_obj(torrent_history.to_dict())
        else:
            site_id, site_name = context.torrent_helper.get_site_by_torrent(torrent=torrent)
            if not site_name:
                return None
            torrent_task = TorrentTask.parse_obj({
                "site": site_id,
                "site_name": site_name,
                "hash": torrent_info.get("hash", ""),
                "title": torrent_info.get("title", ""),
                "size": torrent_info.get("total_size", 0),
                # "pubdate": None,
                # "description": None,
                # "page_url": None,
                # "ratio": torrent_info.get("ratio", 0),
                # "downloaded": torrent_info.get("downloaded", 0),
                # "uploaded": torrent_info.get("uploaded", 0),
                # "seeding_time": torrent_info.get("seeding_time", 0),
                "time": torrent_info.get("add_on", time.time()),
                "hit_and_run": True,
                "hr_source": hr_source,
                "deleted": False,
                "task_type": TaskType.NORMAL
            })

        if not torrent_task:
            return None

        torrent_task.hit_and_run = True
        torrent_task.hr_source = hr_source
        torrent_task.downloader = context.name
        self.__init_hr_status(torrent_task=torrent_task)
        return torrent_task

    def __get_site_config(self, site_name: str) -> Optional[SiteConfig]:
        """"获取站点配置"""
        if not self._hnr_config:
            return None
        return self._hnr_config.get_site_config(site_name=site_name)

    def __get_and_parse_data(self, key: str, model: Type[T]) -> Dict[str, T]:
        """
        获取插件数据
        """
        if not key:
            return {}

        raw_data: Dict[str, dict] = self.__get_data(key=key)
        return {k: model.parse_obj(v) for k, v in raw_data.items()}

    def __get_data(self, key: str):
        """获取插件数据"""
        if not key:
            return {}

        return self.get_data(key=key) or {}

    def __save_data(self, key: str, value: Any):
        """保存插件数据"""
        if not key:
            return

        self.save_data(key=key, value=value)

    @staticmethod
    def __validate_config(config: HNRConfig) -> (bool, str):
        """
        验证配置是否有效
        """
        if not config.enabled and not config.onlyonce:
            return True, "插件未启用，无需进行验证"

        if not config.get_downloaders():
            return False, "下载器不能为空"

        if config.hr_duration <= 0:
            return False, "H&R时间必须大于0"

        if config.hr_deadline_days <= 0:
            return False, "H&R满足要求的期限必须大于0"

        if config.hr_ratio <= 0:
            return False, "H&R分享率必须大于0"

        return True, "所有配置项都有效"

    def __validate_and_fix_config(self, config: dict = None) -> [bool, str]:
        """
        检查并修正配置值
        """
        if not config:
            return False, ""

        try:
            hnr_config = HNRConfig.parse_obj(obj=config)

            result, reason = self.__validate_config(config=hnr_config)
            if result:
                # 过滤掉已删除的站点并保存
                if hnr_config.sites:
                    site_id_to_public_status = {site.get("id"): site.get("public") for site in
                                                self.sites_helper.get_indexers()}
                    hnr_config.sites = [
                        site_id for site_id in hnr_config.sites
                        if site_id in site_id_to_public_status and not site_id_to_public_status[site_id]
                    ]

                    site_infos = {}
                    for site_id in hnr_config.sites:
                        site_info = self.site_oper.get(site_id)
                        if site_info:
                            site_infos[site_id] = site_info
                    hnr_config.site_infos = site_infos

                self._hnr_config = hnr_config
                return True, ""
            else:
                self._hnr_config = None
                return result, reason
        except Exception as e:
            self._hnr_config = None
            logger.error(e)
            return False, str(e)

    def __update_config_if_error(self, config: dict = None, error: str = None):
        """异常时停用插件并保存配置"""
        if config:
            if config.get("enabled", False) or config.get("onlyonce", False):
                config["enabled"] = False
                config["onlyonce"] = False
                self.__log_and_notify_error(
                    f"配置异常，已停用{self.plugin_name}，原因：{error}" if error else f"配置异常，已停用{self.plugin_name}，请检查")
            self.update_config(config)

    def __update_config(self):
        """保存配置"""
        excludes = {"check_period", "site_infos", "site_configs"}
        if not self._hnr_config.site_config_str:
            self._hnr_config.site_config_str = self.__get_demo_config()
        config_mapping = self._hnr_config.to_dict(exclude=excludes)
        self.update_config(config_mapping)

    def __get_site_options(self):
        """获取当前可选的站点"""
        site_options = [{"title": site.get("name"), "value": site.get("id")}
                        for site in self.sites_helper.get_indexers()]
        return site_options

    def __get_plugin_options(self) -> List[dict]:
        """获取插件选项列表"""
        # 获取运行的插件选项
        running_plugins = self.plugin_manager.get_running_plugin_ids()

        # 需要检查的插件名称
        filter_plugins = {"BrushFlow", "BrushFlowLowFreq"}

        # 获取本地插件列表
        local_plugins = self.plugin_manager.get_local_plugins()

        # 初始化插件选项列表
        plugin_options = []

        # 从本地插件中筛选出符合条件的插件
        for local_plugin in local_plugins:
            if local_plugin.id in running_plugins and local_plugin.id in filter_plugins:
                plugin_options.append({
                    "title": f"{local_plugin.plugin_name} v{local_plugin.plugin_version}",
                    "value": local_plugin.id,
                    "name": local_plugin.plugin_name
                })

        # 重新编号，保证显示为 1. 2. 等
        for index, option in enumerate(plugin_options, start=1):
            option["title"] = f"{index}. {option['title']}"

        return plugin_options

    def __log_and_notify_error(self, message):
        """
        记录错误日志并发送系统通知
        """
        logger.error(message)
        self.systemmessage.put(message, title=self.plugin_name)

    def __build_hr_message_text(self, torrent_task: TorrentTask):
        """
        构建关于 H&R 事件的消息文本
        """

        site_config = self.__get_site_config(site_name=torrent_task.site_name)
        additional_seed_time = site_config.additional_seed_time or 0

        msg_parts = []

        if torrent_task.hr_status not in {HNRStatus.IN_PROGRESS, HNRStatus.PENDING}:
            seeding_hours = torrent_task.seeding_time / 3600
            required_seeding_hours = (torrent_task.hr_duration + additional_seed_time)
            required_ratio = torrent_task.hr_ratio

            label_mapping = {
                "site_name": ("站点", str),
                "task_type": ("类型", TorrentTask.format_to_chinese),
                "title": ("标题", str),
                "description": ("描述", str),
                "seeding_time": (
                    "做种时间",
                    lambda x: FormatHelper.format_comparison(seeding_hours, required_seeding_hours, "小时")),
                "ratio": ("分享率", lambda x: FormatHelper.format_comparison(x, required_ratio, "")),
                "deadline_time": ("截止时间", lambda x: torrent_task.formatted_deadline()),
                "hr_status": ("状态", TorrentTask.format_to_chinese),
                "hr_source": ("判定依据", lambda x: torrent_task.hr_source_label),
            }
        else:
            label_mapping = {
                "site_name": ("站点", str),
                "task_type": ("类型", TorrentTask.format_to_chinese),
                "title": ("标题", str),
                "description": ("描述", str),
                "hr_duration": ("H&R时间",
                                lambda x: FormatHelper.format_duration(value=x,
                                                                       additional_time=additional_seed_time,
                                                                       suffix=" 小时")),
                "hr_ratio": ("H&R分享率", lambda x: FormatHelper.format_value(value=x)),
                "deadline_time": ("截止时间", lambda x: torrent_task.formatted_deadline()),
                "hr_status": ("状态", TorrentTask.format_to_chinese),
                "hr_source": ("判定依据", lambda x: torrent_task.hr_source_label),
            }

        for key, (label, formatter) in label_mapping.items():
            value = getattr(torrent_task, key, None)
            if value is not None:
                formatted_value = formatter(value)
                if formatted_value:
                    msg_parts.append(f"{label}：{formatted_value}")

        return "\n".join(msg_parts)

    def __send_hr_message(self, torrent_task, title: str, warn: bool = False):
        """
        发送命中 H&R 种子消息
        """
        if self._hnr_config.notify == NotifyMode.ALWAYS or (warn and self._hnr_config.notify == NotifyMode.ON_ERROR):
            msg_text = self.__build_hr_message_text(torrent_task)
            self.post_message(mtype=NotificationType.SiteMessage, title=title, text=msg_text)

    def __log_and_send_torrent_task_update_message(self, title: str, status: str, reason: str,
                                                   torrent_tasks: List[TorrentTask]):
        """
        记录和发送任务更新消息
        """
        if self._hnr_config.notify == NotifyMode.ALWAYS and torrent_tasks:
            sites_names = ', '.join({task.site_name or "N/A" for task in torrent_tasks})
            first_title = torrent_tasks[0].title or "N/A"
            count = len(torrent_tasks)
            msg = f"站点：{sites_names}\n内容：{first_title} 等 {count} 个种子已经{status}\n原因：{reason}"
            logger.info(f"{title}，{msg}")
            self.__send_message(title=title, message=msg)

    def __send_message(self, title: str, message: str):
        """发送消息"""
        self.post_message(mtype=NotificationType.SiteMessage, title=f"{title}", text=message)

    @staticmethod
    def __get_demo_config():
        """获取默认配置"""
        return """####### 配置说明 BEGIN #######
# 1. 此配置文件专门用于设定各站点的特定配置，包括做种时间、H&R激活状态等。
# 2. 配置项通过数组形式组织，每个站点的配置作为数组的一个元素，以‘-’标记开头。
# 3. 如果某站点的具体配置项与全局配置相同，则无需单独设置该项，默认采用全局配置。
####### 配置说明 END #######

- # 站点名称，用于标识适用于哪个站点
  site_name: '站点1'
  # H&R时间（小时），站点默认的H&R时间，做种时间达到H&R时间后移除标签
  hr_duration: 120.0
  # 附加做种时间（小时），在H&R时间上额外增加的做种时长
  additional_seed_time: 24.0
  # 分享率，做种时期望达到的分享比例，达到目标分享率后移除标签
  # hr_ratio: 2.0 （与全局配置保持一致，无需单独设置，注释处理）
  # H&R激活，站点是否已启用全站H&R，开启后所有种子均视为H&R种子
  hr_active: false
  # H&R满足要求的期限（天数），需在此天数内满足H&R要求
  hr_deadline_days: 14

- # 站点名称，用于标识适用于哪个站点
  site_name: '站点2'
  # H&R时间（小时），站点默认的H&R时间，做种时间达到H&R时间后移除标签
  # hr_duration: 48.0
  # 附加做种时间（小时），在H&R时间上额外增加的做种时长
  # additional_seed_time: 24.0 （与全局配置保持一致，无需单独设置，注释处理）
  # 分享率，做种时期望达到的分享比例，达到目标分享率后移除标签
  # hr_ratio: 1.0
  # H&R激活，站点是否已启用全站H&R，开启后所有种子均视为H&R种子
  hr_active: true
  # H&R满足要求的期限（天数），需在此天数内满足H&R要求
  hr_deadline_days: 14

- # 站点名称，用于标识适用于哪个站点
  site_name: '站点3'
  # H&R时间（小时），站点默认的H&R时间，做种时间达到H&R时间后移除标签
  hr_duration: 36.0
  # 附加做种时间（小时），在H&R时间上额外增加的做种时长
  # additional_seed_time: 24.0 （与全局配置保持一致，无需单独设置，注释处理）
  # 分享率，做种时期望达到的分享比例，达到目标分享率后移除标签
  hr_ratio: 1.0
  # H&R激活，站点是否已启用全站H&R，开启后所有种子均视为H&R种子
  hr_active: true
  # H&R满足要求的期限（天数），需在此天数内满足H&R要求
  hr_deadline_days: 14"""
