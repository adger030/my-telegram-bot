# ===========================
# 标准库
# ===========================
import os
import sys
import asyncio
import uuid
import random
from datetime import datetime, timedelta, time
from collections import defaultdict
import calendar

# ===========================
# 第三方库
# ===========================
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, ReplyKeyboardRemove
from telegram.ext import Application, CommandHandler, MessageHandler, CallbackQueryHandler, filters, ContextTypes, ApplicationBuilder
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from dateutil.parser import parse
import logging
import requests
from telegram.request import HTTPXRequest
from telegram.constants import ChatAction

# ===========================
# 项目内部模块
# ===========================
from config import TOKEN, KEYWORDS, ADMIN_IDS, DATA_DIR, LOGS_PER_PAGE, BEIJING_TZ, REPORT_ADMIN_IDS
from upload_image import upload_image

# ===========================
# 打卡成功后的随机鼓励语（可自行增删）
# ===========================
CHECKIN_QUOTES = [
    "💪 新的一天，加油！",
    "🌟 今天也要元气满满！",
    "🚀 状态在线，冲鸭！",
    "😊 保持好心情，一切都会顺利！",
    "🔥 全力以赴，今天也是闪闪发光的一天！",
    "🍀 祝你今天工作顺利，好运连连！",
    "🎯 专注当下，今天一定很棒！",
    "☀️ 每一份努力都不会白费，加油！",
]

# 固定安慰语（补卡 / 考勤异常时使用）
MAKEUP_COMFORT = "🤗 没关系，补上就好，下次记得准时打卡哦～"
ABNORMAL_COMFORT = "🤗 偶尔出点小状况很正常，下次注意就好，加油！"

CHECKOUT_QUOTES = [
    "🎉 辛苦啦，今天也很棒！",
    "🌙 好好休息，明天继续加油！",
    "👏 今天的你超级努力，为你点赞！",
    "😴 下班啦，记得吃好睡好！",
    "🌈 忙碌了一天，放松一下吧！",
    "💖 感谢你的付出，辛苦了！",
    "🍵 工作告一段落，照顾好自己！",
    "✨ 你已经做得很好了，早点休息！",
]
from cleaner import delete_last_month_data, delete_last_3months_data, delete_last_month_images
from db_pg import (
    init_db, save_message, get_user_logs, save_shift, get_user_name, 
    set_user_name, get_db, transfer_user_data
)
from admin_tools import (
    delete_range_cmd, delete_one_cmd, userlogs_cmd, userlogs_page_callback, transfer_cmd,
    admin_makeup_cmd, export_cmd, export_images_cmd, exportuser_cmd, userlogs_lastmonth_cmd,
    user_delete_cmd, user_update_cmd, user_list_cmd, user_add_cmd, commands_cmd
)
from shift_manager import (
    get_shift_options, get_shift_times, get_shift_times_short,
    list_shifts_cmd, edit_shift_cmd, delete_shift_cmd
)
from logs_utils import build_and_send_logs, send_logs_page
from export import export_excel

app = None  # 全局声明，初始为空

# 仅保留 WARNING 及以上的日志
logging.getLogger("httpx").setLevel(logging.WARNING)  
logging.getLogger("telegram").setLevel(logging.WARNING)
logging.getLogger("telegram.ext").setLevel(logging.WARNING)

logger = logging.getLogger(__name__)

# ===========================
# 提取关键词（例如 #上班打卡、#下班打卡 等）
# ===========================
def extract_keyword(text: str):
    text = text.strip().replace(" ", "")  # 去除空格
    for kw in KEYWORDS:
        if kw in text:
            return kw
    return None

# ===========================
# 发送欢迎信息和操作指南
# ===========================
async def send_welcome(update_or_msg, name):
    welcome_text = (
        f"您好，{name} \n\n"
        "📌 使用说明：\n\n"
        "1️⃣ 向机器人发送“#上班打卡”或“#下班打卡”并附带IP截图；\n"
        "2️⃣ 上班打卡后选择当天班次，提示打卡成功完成打卡；\n"
        "3️⃣ 迟到超过15分钟（未打卡情况）请发送“#补卡”并附带IP截图；\n"
	    "4️⃣ 打卡务必在班次前、后30分钟内完成，否则按照异常处理；\n\n"
        "IP截图必须包含以下信息\n"
        "① 设备编码：本机序列号\n"
        "② 实时IP：指定网站内显示的IP\n"
        "③ 本地时间：电脑任务栏时间（需含月、日、时、分）\n\n"
		"举个例子⬇️\n\n"
        "<a href='https://www.ipaddress.my'>点击这里查看你的IP地址</a>\n\n"
    )
    await update_or_msg.reply_text(welcome_text, parse_mode="HTML")
    await asyncio.sleep(1)
    await update_or_msg.reply_photo(
        photo="https://res.cloudinary.com/dyt56cle1/image/upload/v1757691918/photo-2025-07-28-15-55-19_m9qaap.jpg",
        caption="#上班打卡",
		parse_mode="HTML"
    )

# ===========================
# /start 命令：首次提示输入姓名，否则直接发送欢迎说明
# ===========================
async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    tg_user = update.effective_user
    username = tg_user.username or f"user{tg_user.id}"
    name = get_user_name(username)

    if not name:  # 用户名不在数据库
        await update.message.reply_text("⚠️ 无法使用，请联系部门助理。")
        return

    # 已在数据库，正常欢迎
    await send_welcome(update.message, name)

# ===========================
# /logs 命令：单独查看打卡记录（本月/上月按钮）
# ===========================
async def logs_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    tg_user = update.effective_user
    username = tg_user.username or f"user{tg_user.id}"
    name = get_user_name(username)
    if not name:  # 用户名不在数据库
        await update.message.reply_text("⚠️ 无法使用，请联系部门助理。")
        return

    await update.message.reply_text(
        "查看你的打卡记录：",
        reply_markup=InlineKeyboardMarkup([
            [
                InlineKeyboardButton("📅 本月打卡记录", callback_data="mylogs_open"),
                InlineKeyboardButton("📆 上月打卡记录", callback_data="lastmonth_open"),
            ]
        ])
    )

# ===========================
# 处理纯文本消息
# ===========================
async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    username = msg.from_user.username or f"user{msg.from_user.id}"
    text = msg.text.strip()

    # 🚩 检查数据库里是否有该用户
    name = get_user_name(username)
    if not name:
        await msg.reply_text("⚠️ 无法使用，请联系部门助理。")
        return

    keyword = extract_keyword(text)

    if keyword:
        if keyword == "#上班打卡":
            if has_user_checked_keyword_today_fixed(username, "#上班打卡"):
                await msg.reply_text("⚠️ 今天已经打过上班卡了。")
                return
            await msg.reply_text("❗️请附带IP截图完成上班打卡。")

        elif keyword == "#补卡":
            # 🚫 已有上班卡，禁止补卡
            if has_user_checked_keyword_today_fixed(username, "#上班打卡"):
                await msg.reply_text("⚠️ 今天已有上班卡，不能再补卡。")
                return
            if has_user_checked_keyword_today_fixed(username, "#补卡"):
                await msg.reply_text("⚠️ 今天已经补过卡了。")
                return
            await msg.reply_text("📌 请发送“#补卡”并附IP截图完成补卡。")

        elif keyword == "#下班打卡":
            # 🚫 重复下班卡
            if has_user_checked_keyword_today_fixed(username, "#下班打卡"):
                await msg.reply_text("⚠️ 今天已经打过下班卡了。")
                return
            # 🚫 没有上班卡/补卡
            if not (has_user_checked_keyword_today_fixed(username, "#上班打卡") or
                    has_user_checked_keyword_today_fixed(username, "#补卡")):
                await msg.reply_text("❗ 今天还没有上班打卡，请先打卡或补卡。")
                return
            await msg.reply_text("❗️请附带IP截图完成下班打卡。")


# ========= CALLBACK =========
async def cancel_pending_checkin(context, chat_id, pending_id):
    await asyncio.sleep(60)  # 1分钟超时

    pending_checkins = context.user_data.get("pending_checkins", {})

    if pending_id in pending_checkins:
        pending_checkins.pop(pending_id, None)

        try:
            await context.bot.send_message(
                chat_id=chat_id,
                text="⚠️ 超过1分钟未选择班次，本次打卡已失效，请重新打卡。"
            )
        except Exception:
            pass

async def cancel_pending_makeup(context, chat_id, pending_id):
    await asyncio.sleep(60)

    pending = context.user_data.get("pending_makeups", {})

    if pending_id in pending:
        del pending[pending_id]

        await context.bot.send_message(
            chat_id=chat_id,
            text="⏰ 补卡超时，已自动失效。"
        )


# ===========================
# 打卡异常状态判断（迟到 / 早退 / 超出打卡窗口）
# ===========================
def _combine_shift_start_end(shift_short, ref_date):
    """
    根据班次简称和参考日期，返回该班次的真实开始/结束时间（datetime，已处理跨天）。
    ref_date 应为“上班当天”的日期（例如 I班15:00-00:00，ref_date 为打卡当天，
    结束时间会自动顺延到次日）。
    """
    start_time, end_time = get_shift_times_short()[shift_short]
    shift_start = datetime.combine(ref_date, start_time, tzinfo=BEIJING_TZ)
    shift_end = datetime.combine(ref_date, end_time, tzinfo=BEIJING_TZ)
    if shift_end <= shift_start:
        shift_end += timedelta(days=1)
    return shift_start, shift_end


def get_checkin_status(shift_short, punch_dt, ref_date=None):
    """
    判断【上班打卡】的签到状态。
    返回 None 表示正常（提前或准时）；否则返回异常描述文字。
    规则：
      - 打卡时间不在 [班次开始前30分钟, 班次结束后30分钟] 窗口内 → 严重异常
      - 打卡时间达到 班次开始时间+1分钟 后（如12:00上班，12:01起），迟到 <15 分钟 → “迟到<15分钟”
      - 迟到 ≥15 分钟（仍在窗口内）→ “迟到≥15分钟”
    """
    shift_start, shift_end = _combine_shift_start_end(
        shift_short, ref_date or punch_dt.date()
    )
    window_start = shift_start - timedelta(minutes=30)
    window_end = shift_end + timedelta(minutes=30)

    if punch_dt < window_start or punch_dt > window_end:
        return "打卡时间不在班次开始前30分钟内"

    # 宽限1分钟：上班时间 12:00，则 12:00:59 之前都算正常，12:01 起才算迟到
    if punch_dt < shift_start + timedelta(minutes=1):
        return None  # 提前、准时或1分钟内，正常

    late_minutes = (punch_dt - shift_start).total_seconds() / 60
    if late_minutes < 15:
        return "迟到<15分钟"
    else:
        return "迟到≥15分钟"


def get_checkout_status(shift_short, punch_dt, shift_start=None, shift_end=None):
    """
    判断【下班打卡】的签退状态。
    返回 None 表示正常；否则返回异常描述文字。
    规则：
      - 打卡时间不在 [班次开始前30分钟, 班次结束后30分钟] 窗口内 → 严重异常
      - 打卡时间早于班次真实结束时间 → “早退”
    shift_start / shift_end 可选传入（例如上班打卡的当天日期），
    不传则以 punch_dt 所在日期为参考日推算。
    """
    if shift_start is None or shift_end is None:
        shift_start, shift_end = _combine_shift_start_end(shift_short, punch_dt.date())

    window_start = shift_start - timedelta(minutes=30)
    window_end = shift_end + timedelta(minutes=30)

    if punch_dt < window_start or punch_dt > window_end:
        return "打卡时间不在班次结束后30分钟内"

    if punch_dt < shift_end:
        return "早退"

    return None


# ===========================
# 处理带图片的打卡消息（保留原功能，新增 I班限制）
# ===========================
async def handle_photo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    username = msg.from_user.username or f"user{msg.from_user.id}"
    caption = msg.caption or ""
    keyword = extract_keyword(caption)

    # 🚩 检查数据库是否登记过
    name = get_user_name(username)
    if not name:
        await msg.reply_text("⚠️ 无法使用，请联系部门助理。")
        return

    if not keyword:
        await msg.reply_text("❗ 图片必须附加关键词：#上班打卡 / #下班打卡 / #补卡")
        return

    # 下载图片（≤1MB）
    photo = msg.photo[-1]
    file = await photo.get_file()

    if file.file_size > 1024 * 1024:
        await msg.reply_text("❗ 图片太大，不能超过1MB。")
        return

    today_str = datetime.now(BEIJING_TZ).strftime("%Y-%m-%d")
    tmp_path = f"/tmp/{today_str}_{username}_{keyword}.jpg"

    await file.download_to_drive(tmp_path)

    image_url = upload_image(tmp_path)

    os.remove(tmp_path)

    now = datetime.now(BEIJING_TZ)

    # ==========================
    # 上班打卡
    # ==========================
    if keyword == "#上班打卡":

        # 今日已打上班卡
        if has_user_checked_keyword_today_fixed(username, "#上班打卡"):
            await msg.reply_text("⚠️ 今天已经打过上班卡了。")
            return

        # I班跨天限制
        if 0 <= now.hour < 6:
            await msg.reply_text("⚠️ 已经打过上班卡，请勿重复。")
            return

        # ==========================
        # 创建待确认任务（企业级）
        # ==========================
        pending_id = str(uuid.uuid4())

        if "pending_checkins" not in context.user_data:
            context.user_data["pending_checkins"] = {}

        context.user_data["pending_checkins"][pending_id] = {
            "username": username,
            "name": name,
            "image_url": image_url,
            "timestamp": now,
            "keyword": keyword
        }

        keyboard = [
            [
                InlineKeyboardButton(
                    v,
                    callback_data=f"shift:{pending_id}:{k}"
                )
            ]
            for k, v in get_shift_options().items()
        ]

        await msg.reply_text(
            "请选择今天的班次：",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )

        # 1分钟超时自动失效
        asyncio.create_task(
            cancel_pending_checkin(
                context,
                msg.chat_id,
                pending_id
            )
        )

        return

    # ==========================
    # 补卡
    # ==========================
    elif keyword == "#补卡":

        # 今日已有上班卡
        if has_user_checked_keyword_today_fixed(username, "#上班打卡"):
            await msg.reply_text("⚠️ 今天已有上班卡，不能再补卡。")
            return

        # 今日已补卡
        if has_user_checked_keyword_today_fixed(username, "#补卡"):
            await msg.reply_text("⚠️ 今天已经补过卡了。")
            return

        # 凌晨补卡算前一天
        target_date = (
            (now - timedelta(days=1)).date()
            if now.hour < 6
            else now.date()
        )

        # ==========================
        # 创建补卡待确认任务
        # ==========================
        pending_id = str(uuid.uuid4())

        if "pending_makeups" not in context.user_data:
            context.user_data["pending_makeups"] = {}

        context.user_data["pending_makeups"][pending_id] = {
            "username": username,
            "name": name,
            "image_url": image_url,
            "date": target_date,
            "timestamp": now,
            "keyword": keyword
        }

        keyboard = [
            [
                InlineKeyboardButton(
                    v,
                    callback_data=f"makeup_shift:{pending_id}:{k}"
                )
            ]
            for k, v in get_shift_options().items()
        ]

        await msg.reply_text(
            "请选择要补卡的班次：",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )

        # 1分钟超时自动失效
        asyncio.create_task(
            cancel_pending_makeup(
                context,
                msg.chat_id,
                pending_id
            )
        )

        return

    # ==========================
    # 下班打卡
    # ==========================
    elif keyword == "#下班打卡":

        # 必须先有上班卡或补卡
        if not (
            has_user_checked_keyword_today_fixed(username, "#上班打卡")
            or
            has_user_checked_keyword_today_fixed(username, "#补卡")
        ):
            await msg.reply_text("❗ 今天还没有上班打卡，请先打卡或补卡。")
            return

        # 获取最近一次上班记录
        logs = get_user_logs(
            username,
            now - timedelta(days=1),
            now
        )

        last_shift = None
        last_shift_full = None
        last_check_in = None

        for ts, kw, shift in reversed(logs):
            if kw in ("#上班打卡", "#补卡"):
                last_check_in = ts if isinstance(ts, datetime) else parse(ts)
                last_shift = shift.split("（")[0] if shift else None
                last_shift_full = shift
                break

        if not last_shift:
            await msg.reply_text("⚠️ 未找到有效的班次，无法下班打卡。")
            return

        # ==========================
        # 班次时间限制
        # ==========================
        today = last_check_in.date()

        if last_shift == "F班":

            deadline = datetime.combine(
                today,
                time(22, 0),
                tzinfo=BEIJING_TZ
            )

            shift_start = datetime.combine(
                today,
                time(12, 0),
                tzinfo=BEIJING_TZ
            )

            shift_end = deadline

        elif last_shift == "I班":

            deadline = datetime.combine(
                today + timedelta(days=1),
                time(1, 0),
                tzinfo=BEIJING_TZ
            )

            shift_start = datetime.combine(
                today,
                time(15, 0),
                tzinfo=BEIJING_TZ
            )

            shift_end = deadline

        else:
            await msg.reply_text("⚠️ 班次信息错误，无法下班打卡。")
            return

        # 当前班次内是否已打下班卡
        logs_for_shift = get_user_logs(
            username,
            shift_start,
            shift_end
        )

        if any(
            kw2 == "#下班打卡" and shift2 == last_shift
            for _, kw2, shift2 in logs_for_shift
        ):
            await msg.reply_text(f"⚠️ {last_shift} 已经打过下班卡了。")
            return

        # 保存下班卡
        save_message(
            username=username,
            name=name,
            content=image_url,
            timestamp=now,
            keyword=keyword,
            shift=last_shift
        )

        # 暂存本次下班打卡记录信息，供“取消打卡”按钮回调时定位要删除的记录
        checkout_id = str(uuid.uuid4())
        context.user_data.setdefault("checkout_records", {})[checkout_id] = {
            "username": username,
            "timestamp": now,
        }

        buttons = [
            [
                InlineKeyboardButton(
                    "❌ 取消打卡（仅限10分钟内）",
                    callback_data=f"cancel_checkout:{checkout_id}"
                )
            ]
        ]

        markup = InlineKeyboardMarkup(buttons)

        # ⬇ 计算签退异常状态（早退 / 超出打卡窗口）
        # 注意：这里不能直接用上面 shift_end（那是允许打下班卡的截止时间，
        # 例如 I班为次日01:00，比班次真实结束时间00:00多留了1小时缓冲），
        # 早退判断需要用班次“真实”结束时间，所以单独用 today 重新推算。
        real_shift_start, real_shift_end = _combine_shift_start_end(last_shift, today)
        checkout_status = get_checkout_status(
            last_shift, now, shift_start=real_shift_start, shift_end=real_shift_end
        )

        # 显示完整班次名（含时间段）；若记录里只有简称，则从班次配置里补全
        shift_display = last_shift_full
        if not shift_display or "（" not in shift_display:
            shift_display = next(
                (v for v in get_shift_options().values() if v.startswith(last_shift)),
                last_shift,
            )

        checkout_text = (
            f"✅ 下班打卡成功！\n"
            f"姓名：{name}\n"
            f"日期：{today.month}月{today.day}日\n"
            f"班次：{shift_display}\n"
            f"签退时间：{now.strftime('%H:%M')}{' （次日）' if now.date() > today else ''}"
        )
        if checkout_status:
            checkout_text += f"\n签退异常：{checkout_status}"
            checkout_text += f"\n\n{ABNORMAL_COMFORT}"
        else:
            checkout_text += f"\n\n{random.choice(CHECKOUT_QUOTES)}"

        sent_msg = await msg.reply_text(
            checkout_text,
            reply_markup=markup
        )

        # 10分钟后自动移除“取消打卡”按钮
        asyncio.create_task(
            remove_cancel_button(
                context.bot,
                sent_msg.chat_id,
                sent_msg.message_id
            )
        )

        return

    # ==========================
    # 未知关键词
    # ==========================
    else:
        await msg.reply_text("⚠️ 未知打卡类型")

# ===========================
# 自动移除按钮函数
# ===========================
async def remove_cancel_button(bot, chat_id, message_id, delay=600):
    """
    delay 秒后（默认10分钟）自动移除“取消打卡”按钮。
    若消息已被用户操作（如已取消打卡）导致编辑失败，会被静默忽略。
    """
    await asyncio.sleep(delay)

    try:
        await bot.edit_message_reply_markup(
            chat_id=chat_id,
            message_id=message_id,
            reply_markup=None
        )
    except Exception:
        pass


# ===========================
# 选择上班班次回调
# ===========================
async def shift_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    username = query.from_user.username or f"user{query.from_user.id}"

    try:
        _, pending_id, shift_code = query.data.split(":")
    except ValueError:
        await query.edit_message_text("⚠️ 数据异常，请重新打卡。")
        return

    pending_checkins = context.user_data.get("pending_checkins", {})
    pending = pending_checkins.get(pending_id)

    # 超时 or 已失效
    if not pending:
        await query.edit_message_text(
            "⚠️ 打卡已超时或失效，请重新打卡。"
        )
        return

    shift_name = get_shift_options()[shift_code]

    # ✅ 正式保存数据库
    save_message(
        username=pending["username"],
        name=pending["name"],
        content=pending["image_url"],
        timestamp=pending["timestamp"],
        keyword=pending["keyword"],
        shift=shift_name
    )

    # 删除待确认
    pending_checkins.pop(pending_id, None)

    # ⬇ 计算签到异常状态（迟到 / 超出打卡窗口）
    shift_short = shift_name.split("（")[0]
    checkin_status = get_checkin_status(shift_short, pending["timestamp"])

    punch_date = pending["timestamp"]
    new_text = (
        f"✅ 上班打卡成功！\n"
        f"姓名：{pending['name']}\n"
        f"日期：{punch_date.month}月{punch_date.day}日\n"
        f"班次：{shift_name}\n"
        f"签到时间：{punch_date.strftime('%H:%M')}"
    )
    if checkin_status:
        new_text += f"\n签到异常：{checkin_status}"
        new_text += f"\n\n{ABNORMAL_COMFORT}"
    else:
        new_text += f"\n\n{random.choice(CHECKIN_QUOTES)}"

    # 暂存本次打卡记录信息，供“取消打卡”按钮回调时定位要删除的记录
    checkin_id = str(uuid.uuid4())
    context.user_data.setdefault("checkin_records", {})[checkin_id] = {
        "username": pending["username"],
        "timestamp": pending["timestamp"],
    }
    buttons = [
        [
            InlineKeyboardButton(
                "❌ 取消打卡（仅限10分钟内）",
                callback_data=f"cancel_checkin:{checkin_id}"
            )
        ]
    ]

    await query.edit_message_text(
        new_text,
        reply_markup=InlineKeyboardMarkup(buttons)
    )

    # 10分钟后自动移除“取消打卡”按钮
    asyncio.create_task(
        remove_cancel_button(
            context.bot,
            query.message.chat_id,
            query.message.message_id
        )
    )

# ===========================
# 取消打卡（仅限上班打卡，仅限打卡后10分钟内可取消，不限次数）
# ===========================
CHECKIN_CANCEL_WINDOW = timedelta(minutes=10)


def delete_checkin_record(username, ts, keyword):
    """删除指定的一条打卡记录，返回是否删除成功"""
    with get_db() as conn:
        cur = conn.cursor()
        cur.execute("""
            DELETE FROM messages
            WHERE username=%s AND keyword=%s AND timestamp=%s
        """, (username, keyword, ts))
        deleted = cur.rowcount
        conn.commit()

    return deleted > 0


async def cancel_checkin_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query

    try:
        checkin_id = query.data.split(":", 1)[1]
    except (IndexError, ValueError):
        await query.answer("⚠️ 数据异常，请重新操作。", show_alert=True)
        return

    records = context.user_data.get("checkin_records", {})
    record = records.get(checkin_id)

    if not record:
        await query.answer("⚠️ 该操作已过期，无法取消打卡。", show_alert=True)
        return

    username = record["username"]
    now = datetime.now(BEIJING_TZ)

    # 🚫 超过10分钟不能取消
    if now - record["timestamp"] > CHECKIN_CANCEL_WINDOW:
        await query.answer("⚠️ 已超过10分钟，不能取消上班打卡。", show_alert=True)
        return

    # 🚫 已完成下班打卡，不能再取消上班打卡
    today_start = datetime.combine(now.date(), time.min, tzinfo=BEIJING_TZ)
    logs = get_user_logs(username, today_start, now)
    if any(
        kw == "#下班打卡" and ts.astimezone(BEIJING_TZ).hour >= 6
        for ts, kw, _ in logs
    ):
        await query.answer("⚠️ 已完成下班打卡，不能取消上班打卡。", show_alert=True)
        return

    # 删除本次上班打卡记录
    deleted = delete_checkin_record(username, record["timestamp"], "#上班打卡")
    if not deleted:
        await query.answer("⚠️ 未找到对应的打卡记录，可能已被处理。", show_alert=True)
        return

    # 记录审计日志（用于留痕，不再用于次数限制）
    save_message(
        username=username,
        name=get_user_name(username) or username,
        content="取消打卡",
        timestamp=now,
        keyword="#取消打卡",
        shift=""
    )

    records.pop(checkin_id, None)

    await query.answer("✅ 已取消本次上班打卡")
    await query.edit_message_text(
        f"✅ 已取消本次上班打卡。"
    )


# ===========================
# 取消打卡（下班打卡，仅限10分钟内可取消；与上班打卡的取消互相独立）
# ===========================
CHECKOUT_CANCEL_WINDOW = timedelta(minutes=10)


async def cancel_checkout_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query

    try:
        checkout_id = query.data.split(":", 1)[1]
    except (IndexError, ValueError):
        await query.answer("⚠️ 数据异常，请重新操作。", show_alert=True)
        return

    records = context.user_data.get("checkout_records", {})
    record = records.get(checkout_id)

    if not record:
        await query.answer("⚠️ 该操作已过期，无法取消打卡。", show_alert=True)
        return

    username = record["username"]
    now = datetime.now(BEIJING_TZ)

    # 🚫 超过10分钟不能取消
    if now - record["timestamp"] > CHECKOUT_CANCEL_WINDOW:
        await query.answer("⚠️ 已超过10分钟，不能取消下班打卡。", show_alert=True)
        return

    # 删除本次下班打卡记录
    deleted = delete_checkin_record(username, record["timestamp"], "#下班打卡")
    if not deleted:
        await query.answer("⚠️ 未找到对应的打卡记录，可能已被处理。", show_alert=True)
        return

    # 记录审计日志（独立关键词，不占用上班打卡的每日取消名额，也不会被统计报表误判）
    save_message(
        username=username,
        name=get_user_name(username) or username,
        content="取消下班打卡",
        timestamp=now,
        keyword="#取消下班打卡",
        shift=""
    )

    records.pop(checkout_id, None)

    await query.answer("✅ 已取消本次下班打卡")
    await query.edit_message_text(
        "✅ 已取消本次下班打卡，你可以重新发送“#下班打卡”。"
    )


# ===========================
# 检查用户当天是否已经打过指定关键词的卡（最终版）
# ===========================
def has_user_checked_keyword_today_fixed(username, keyword):
    """
    检查用户当天是否已经打过某种卡
    规则：
      - 上班卡和补卡视为同一类，只能打一次
      - 下班卡只能打一次
      - 凌晨 0-6 点的补卡/下班卡算前一天
    """
    now = datetime.now(BEIJING_TZ)

    # 关键：凌晨跨天处理
    if keyword in ("#下班打卡", "#补卡") and now.hour < 6:
        ref_day = now - timedelta(days=1)
    else:
        ref_day = now

    start = ref_day.replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)

    with get_db() as conn:
        cur = conn.cursor()
        cur.execute("""
            SELECT keyword, timestamp
            FROM messages
            WHERE username=%s
              AND timestamp >= %s
              AND timestamp < %s
            ORDER BY timestamp ASC, id ASC
        """, (username, start, end))
        rows = cur.fetchall()

    has_up = False   # 记录是否已有上班/补卡
    has_down = False # 记录是否已有下班

    for kw, ts in rows:
        ts_local = ts.astimezone(BEIJING_TZ)

        # 🚫 凌晨 0-6 点的补卡/下班算前一天，忽略掉
        if kw in ("#下班打卡", "#补卡") and ts_local.hour < 6:
            continue

        if kw in ("#上班打卡", "#补卡"):
            has_up = True
        elif kw == "#下班打卡":
            has_down = True

    # ---- 限制逻辑 ----
    if keyword in ("#上班打卡", "#补卡"):
        return has_up   # 只要已有上班或补卡，就禁止
    if keyword == "#下班打卡":
        return has_down # 只要已有下班，就禁止

    return False

# ===========================
# 处理补卡回调按钮（用户选择班次后执行）
# ===========================
async def makeup_shift_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()  # 先应答按钮点击事件
 
    try:
        _, pending_id, shift_code = query.data.split(":")
    except ValueError:
        await query.edit_message_text("⚠️ 数据异常，请重新发送“#补卡”。")
        return
 
    pending_makeups = context.user_data.get("pending_makeups", {})
    data = pending_makeups.get(pending_id)
 
    if not data:
        await query.edit_message_text("⚠️ 补卡已超时或失效，请重新发送“#补卡”。")
        return
 
    # shift_code 已从 callback_data 中解析
    shift_name = get_shift_options()[shift_code]  # 转换为完整班次名
    shift_short = shift_name.split("（")[0]  # 提取班次简称（F班/I班等）
 
    # 当前时间（北京时间）
    now = datetime.now(BEIJING_TZ)
 
    # 🚫 时间窗口限制
    if shift_short == "I班" and (6 <= now.hour < 15):
        await query.edit_message_text("⚠️ 当前时间段禁止补 I 班（06:00-15:00 不能补卡）。")
        return
    if shift_short == "F班" and now.hour < 12:
        await query.edit_message_text("⚠️ 当前时间段禁止补 F 班（12:00 之前不能补卡）。")
        return
 
    # 获取班次上班时间
    start_time, _ = get_shift_times_short()[shift_short]
    punch_dt = datetime.combine(data["date"], start_time, tzinfo=BEIJING_TZ)
 
    # 保存补卡信息
    save_message(
        username=data["username"],
        name=data["name"],
        content=data["image_url"],  # 补卡截图 URL
        timestamp=punch_dt,
        keyword="#上班打卡",
        shift=shift_name + "（补卡）"
    )
 
    # 成功提示并清除上下文补卡信息
    makeup_date = data["date"]
    await query.edit_message_text(
        f"✅ 补卡成功！\n"
        f"姓名：{data['name']}\n"
        f"日期：{makeup_date.month}月{makeup_date.day}日\n"
        f"班次：{shift_name}\n\n"
        f"{MAKEUP_COMFORT}"
    )
    pending_makeups.pop(pending_id, None)

# ===========================
# /lastmonth 命令
# ===========================
async def lastmonth_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    tg_user = update.effective_user
    username = tg_user.username
    fallback_username = f"user{tg_user.id}"

    now = datetime.now(BEIJING_TZ)
    # 计算上个月的年月
    if now.month == 1:
        year, month = now.year - 1, 12
    else:
        year, month = now.year, now.month - 1

    # 上个月第一天
    first_day_prev = datetime(year, month, 1, tzinfo=BEIJING_TZ)
    # 本月第一天
    first_day_this = datetime(now.year, now.month, 1, tzinfo=BEIJING_TZ)

    # 查询范围：上个月 1号 00:00 → 本月 1号 01:00
    start = first_day_prev.replace(hour=1, minute=0, second=0, microsecond=0)
    end = first_day_this.replace(hour=1, minute=0, second=0, microsecond=0)

    logs = get_user_logs(username, start, end) if username else None
    if not logs:
        logs = get_user_logs(fallback_username, start, end)

    await build_and_send_logs(update, context, logs, "上月打卡", key="lastmonth", period_start=start, period_end=end)


# ===========================
# /mylogs 命令
# ===========================
async def mylogs_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    tg_user = update.effective_user
    username = tg_user.username
    fallback_username = f"user{tg_user.id}"

    now = datetime.now(BEIJING_TZ)

    # 本月第一天 01:00
    first_day_this = now.replace(day=1, hour=1, minute=0, second=0, microsecond=0)

    # 下个月第一天 01:00（留 1 小时用于跨天下班卡）
    first_day_next = (first_day_this + timedelta(days=32)).replace(day=1, hour=1, minute=0, second=0, microsecond=0)

    # 查询范围：本月 1日 01:00 → 下月 1日 01:00
    start = first_day_this
    end = first_day_next

    logs = get_user_logs(username, start, end) if username else None
    if not logs:
        logs = get_user_logs(fallback_username, start, end)

    await build_and_send_logs(update, context, logs, "本月打卡", key="mylogs", period_start=start, period_end=end)



# ===========================
# 🔙 返回主菜单（打卡记录入口）
# ===========================
async def back_to_menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    await query.edit_message_text(
        "查看你的打卡记录：",
        reply_markup=InlineKeyboardMarkup([
            [
                InlineKeyboardButton("📅 本月打卡记录", callback_data="mylogs_open"),
                InlineKeyboardButton("📆 上月打卡记录", callback_data="lastmonth_open"),
            ]
        ])
    )

# ===========================
# 发送分页内容
# ===========================	
async def logs_page_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    # 从 callback_data 提取 key
    key = "mylogs" if query.data.startswith("mylogs") else "lastmonth"

    if f"{key}_pages" not in context.user_data:
        await query.edit_message_text(f"⚠️ 会话已过期，请重新使用 /{key}")
        return

    pages_info = context.user_data[f"{key}_pages"]
    total_pages = len(pages_info["pages"])
    if query.data.endswith("prev") and pages_info["page_index"] > 0:
        pages_info["page_index"] -= 1
    elif query.data.endswith("next") and pages_info["page_index"] < total_pages - 1:
        pages_info["page_index"] += 1

    await send_logs_page(update, context, key=key)

# ===========================
# 单实例检查：防止重复启动 Bot
# ===========================
def check_existing_instance():
    lock_file = "/tmp/bot.lock"
    if os.path.exists(lock_file):
        # 若锁文件存在，读取其中的 PID，检测进程是否存活
        with open(lock_file) as f:
            pid = int(f.read())
            if os.path.exists(f"/proc/{pid}"):
                print("⚠️ 检测到已有 Bot 实例在运行，退出。")
                sys.exit(1)

    # 创建锁文件，写入当前进程 PID
    with open(lock_file, "w") as f:
        f.write(str(os.getpid()))

    # 注册退出时清理锁文件
    import atexit
    atexit.register(lambda: os.remove(lock_file) if os.path.exists(lock_file) else None)

# ===========================
# 生成并发送上月报表
# ===========================
async def send_custom_report(bot, start_dt, end_dt, title=None):
    """
    通用报表发送函数（支持 datetime 精确到秒）
    start_dt / end_dt 需为 datetime，并包含 tzinfo（BEIJING_TZ）
    """

    # 安全检查：如果没 tzinfo，自动补北京时区
    if start_dt.tzinfo is None:
        start_dt = start_dt.replace(tzinfo=BEIJING_TZ)
    if end_dt.tzinfo is None:
        end_dt = end_dt.replace(tzinfo=BEIJING_TZ)

    # 标题自动生成
    if title is None:
        title = f"{start_dt.strftime('%Y-%m-%d %H:%M')} ~ {end_dt.strftime('%Y-%m-%d %H:%M')} 报表"

    now = datetime.now(BEIJING_TZ)

    # ⬇ 核心：导出精确到秒的区间报表
    excel_path = export_excel(start_dt, end_dt)

    # 群发给管理员
    for admin_id in REPORT_ADMIN_IDS:
        try:
            await bot.send_document(
                chat_id=admin_id,
                document=open(excel_path, "rb"),
                caption=f"📊 {title}\n生成时间：{now.strftime('%Y-%m-%d %H:%M')}"
            )
            logger.info(f"✅ 已发送 {title} 给管理员 {admin_id}")
        except Exception as e:
            logger.error(f"❌ 发送报表给管理员 {admin_id} 失败: {e}")

async def send_monthly_report(bot):
    now = datetime.now(BEIJING_TZ)

    # 本月 1 号 01:00:00
    first_day_this_month = datetime(
        now.year, now.month, 1, 1, 0, 0, tzinfo=BEIJING_TZ
    )

    # 上个月 1 号 02:00:00
    first_day_last_month = (first_day_this_month - timedelta(days=1)).replace(
        day=1, hour=2, minute=0, second=0, microsecond=0
    )

    title = f"{first_day_last_month.year}年{first_day_last_month.month:02d}月报表"

    await send_custom_report(
        bot,
        start_dt=first_day_last_month,
        end_dt=first_day_this_month,
        title=title
    )

# ===========================
# 调度任务设置
# ===========================
def setup_scheduler(bot):
    scheduler = AsyncIOScheduler(timezone=BEIJING_TZ)

    scheduler.add_job(
        send_monthly_report,
        CronTrigger(day=1, hour=11, minute=00, timezone=BEIJING_TZ),
        args=[bot],
        id="send_report",
        replace_existing=True,
    )

    scheduler.add_job(
        delete_last_3months_data,
        CronTrigger(day=1, hour=14, minute=00, timezone=BEIJING_TZ),
        id="clean_data",
        replace_existing=True,
    )

    # 每月1日 13:00 删除上个月的图片（仅清空 image_url，保留打卡记录）
    scheduler.add_job(
        delete_last_month_images,
        CronTrigger(day=1, hour=13, minute=00, timezone=BEIJING_TZ),
        id="clean_images",
        replace_existing=True,
    )

    return scheduler 

async def on_startup(app: Application):
    # 此时 event loop 已经运行
    scheduler = setup_scheduler(app.bot)
    scheduler.start()
    logger.info("✅ APScheduler 已启动（在 event loop 运行后）")
	
def main():
    init_db()  
    # ✅ 初始化数据库（创建表、索引等，确保运行环境准备就绪）
	
    # ===========================
    # 初始化 Telegram Bot 应用
    # ===========================
    request = HTTPXRequest(
        connect_timeout=30.0,
        read_timeout=60.0,
        write_timeout=60.0,
        pool_timeout=30.0
    )
    global app
    app = Application.builder().token(TOKEN).request(request).post_init(on_startup).build()
	
    os.makedirs(DATA_DIR, exist_ok=True)  
    # ✅ 确保数据存储目录存在，用于导出文件、缓存等

	
    # ===========================
    # ✅ 注册命令处理器（/命令）
    # ===========================

    app.add_handler(CommandHandler("list_shift", list_shifts_cmd))      # /list_shift：查看当前班次配置
    app.add_handler(CommandHandler("edit_shift", edit_shift_cmd))        # /edit_shift：管理员添加/修改班次
    app.add_handler(CommandHandler("delete_shift", delete_shift_cmd))    # /delete_shift：管理员删除班次
	
    app.add_handler(CommandHandler("start", start_cmd))                  # /start：欢迎信息 & 姓名登记
    app.add_handler(CommandHandler("logs", logs_cmd))                    # /logs：单独查看打卡记录（本月/上月按钮）
    app.add_handler(CommandHandler("mylogs", mylogs_cmd))                # /mylogs：查看本月打卡记录（分页）
    app.add_handler(CommandHandler("lastmonth", lastmonth_cmd))			 # /lastmonth：查看上月打卡记录（分页）
    app.add_handler(CommandHandler("userlogs", userlogs_cmd))            # /userlogs @username：查看指定用户本月打卡记录（管理员）
    app.add_handler(CommandHandler("userlogs_lastmonth", userlogs_lastmonth_cmd))	# /userlogs_lastmonth @username：查看指定用户上月打卡记录（管理员）
	
    app.add_handler(CommandHandler("export", export_cmd))                # /export：导出考勤 Excel（管理员）
    app.add_handler(CommandHandler("export_images", export_images_cmd))  # /export_images：导出打卡截图 ZIP（管理员）
    app.add_handler(CommandHandler("export_user", exportuser_cmd)) 		 # /export_user 张三 2025-08-01 2025-08-25  导出个人考勤（管理员）
	
    app.add_handler(CommandHandler("makeup", admin_makeup_cmd))    		 # /admin_makeup：管理员为员工补卡
    app.add_handler(CommandHandler("transfer", transfer_cmd))            # /transfer：用户数据迁移（改用户名时用）
	
    app.add_handler(CommandHandler("delete_range", delete_range_cmd))    # /delete_range：删除指定时间范围的打卡记录（管理员）
    app.add_handler(CommandHandler("delete_one", delete_one_cmd))        # /delete_one：删除单条打卡记录（管理员）
	
    app.add_handler(CommandHandler("user_list", user_list_cmd))			 # /user_list：查看用户
    app.add_handler(CommandHandler("user_update", user_update_cmd))		 # /user_update：编辑用户
    app.add_handler(CommandHandler("user_delete", user_delete_cmd))		 # /user_delete：删除用户
    app.add_handler(CommandHandler("user_add", user_add_cmd))		     # /user_add：新增用户

    app.add_handler(CommandHandler("commands", commands_cmd))		 	 # /commands：指令菜单
	
    # ===========================
    # ✅ 注册消息处理器（监听非命令消息）
    # ===========================
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))  # 普通文本消息（识别打卡关键词）
    app.add_handler(MessageHandler(filters.PHOTO, handle_photo))                   # 图片消息（识别打卡截图）
    # 监听所有贴纸消息
   # app.add_handler(MessageHandler(filters.Sticker.ALL, get_sticker_id))

    # ===========================
    # ✅ 注册回调按钮处理器（InlineKeyboard）
    # ===========================
    app.add_handler(CallbackQueryHandler(shift_callback, pattern=r"^shift:"))               # 用户点击“选择上班班次”按钮
    app.add_handler(CallbackQueryHandler(makeup_shift_callback, pattern=r"^makeup_shift:")) # 用户点击“选择补卡班次”按钮
    app.add_handler(CallbackQueryHandler(logs_page_callback, pattern="^(mylogs|lastmonth)_(prev|next)$")) # 用户点击“我的打卡记录”翻页按钮
    app.add_handler(CallbackQueryHandler(userlogs_page_callback, pattern=r"^(userlogs|userlogs_lastmonth)_(prev|next)$")) # 管理员查看“指定用户打卡记录”翻页按钮
    app.add_handler(CallbackQueryHandler(mylogs_cmd, pattern="^mylogs_open$"))
    app.add_handler(CallbackQueryHandler(lastmonth_cmd, pattern="^lastmonth_open$"))
    app.add_handler(CallbackQueryHandler(back_to_menu_callback, pattern="^back_to_menu$"))
    app.add_handler(CallbackQueryHandler(cancel_checkin_callback, pattern=r"^cancel_checkin:"))
    app.add_handler(CallbackQueryHandler(cancel_checkout_callback, pattern=r"^cancel_checkout:"))

    # ===========================
    # 启动 Bot
    # ===========================
    print("🤖 Bot 启动时间:", datetime.now(BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S"))
    app.run_polling()  # 开始长轮询，持续接收 Telegram 消息


if __name__ == "__main__":
    check_existing_instance()  # ✅ 单实例检查，防止重复运行
    main()                     # ✅ 启动主函数
