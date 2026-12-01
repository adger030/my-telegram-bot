import os
import re
import pandas as pd
import pytz
import logging
from datetime import datetime, timedelta
from config import DATA_DIR, DATABASE_URL, BEIJING_TZ
import cloudinary
import cloudinary.uploader
from openpyxl import Workbook, load_workbook
from openpyxl.styles import PatternFill, Font, Alignment, Border, Side
from shift_manager import get_shift_times_short
from sqlalchemy import create_engine
from db_pg import get_conn 


# ===========================
# 基础配置
# ===========================
logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s: %(message)s")

# ===========================
# 文件名安全化（去除非法字符）
# ===========================
def safe_filename(name: str) -> str:
    return re.sub(r'[\\/*?:"<>|]', "_", str(name))

# ===========================
# 迟到分钟数 / 签到异常窗口判断（均按“时分”做环形计算，不依赖日期，兼容跨天班次）
# ===========================
def _time_to_minutes(t) -> int:
    return t.hour * 60 + t.minute

def _late_minutes(ts_time, start_time) -> int:
    """打卡时间相对班次开始时间晚了多少分钟（环形计算，兼容跨天）"""
    return (_time_to_minutes(ts_time) - _time_to_minutes(start_time)) % 1440

def _is_late(ts_time, start_time) -> bool:
    """迟到判断：晚于班次开始时间满 1 分钟才算迟到（如 12:00 上班，12:01:00 起算迟到，12:00:59 不算）"""
    t = ts_time.hour * 3600 + ts_time.minute * 60 + ts_time.second
    s = start_time.hour * 3600 + start_time.minute * 60 + start_time.second
    return t - s >= 60

def _in_shift_window(ts_time, start_time, end_time, margin: int = 30) -> bool:
    """打卡时间是否落在【班次开始前margin分钟，班次结束后margin分钟】这个窗口内（环形计算，兼容跨天班次）"""
    t = _time_to_minutes(ts_time)
    s = (_time_to_minutes(start_time) - margin) % 1440
    e = (_time_to_minutes(end_time) + margin) % 1440
    if s <= e:
        return s <= t <= e
    else:
        return t >= s or t <= e

def _late_tag(ts_time, start_time) -> str:
    """根据迟到分钟数生成迟到分档标签"""
    minutes = _late_minutes(ts_time, start_time)
    return "迟到（≥15分钟）" if minutes >= 15 else "迟到（<15分钟）"

# ===========================
# 上传文件到 Cloudinary
# ===========================
def upload_to_cloudinary(file_path: str) -> str | None:
    try:
        result = cloudinary.uploader.upload(
            file_path,
            resource_type="raw",
            folder="telegram_exports",
            public_id=os.path.splitext(os.path.basename(file_path))[0]
        )
        return result.get("secure_url")
    except Exception as e:
        logging.error(f"❌ Cloudinary 上传失败: {e}")
        return None

# ===========================
# 读取数据库数据到 DataFrame
# ===========================
def _fetch_data(start_datetime: datetime, end_datetime: datetime) -> pd.DataFrame:
    try:
        engine = create_engine(DATABASE_URL)
        query = """
        SELECT username, name, content, timestamp, keyword, shift 
        FROM messages 
        WHERE timestamp BETWEEN %(start)s AND %(end)s
        """
        params = {
            "start": start_datetime.astimezone(pytz.UTC),
            "end": end_datetime.astimezone(pytz.UTC)
        }
        # 分块读取（避免大数据内存溢出）
        df_iter = pd.read_sql_query(query, engine, params=params, chunksize=50000)
        df = pd.concat(df_iter, ignore_index=True)
        logging.info(f"✅ 数据读取完成，共 {len(df)} 条记录")
    except Exception as e:
        logging.error(f"❌ 无法连接数据库或读取数据: {e}")
        return pd.DataFrame()

    if df.empty:
        return df

    # 时间转为北京时区
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True).dt.tz_convert(BEIJING_TZ)
    df = df.dropna(subset=["timestamp"]).copy()

    # 只保留真正的打卡类记录，过滤掉 #取消打卡 等审计类关键词
    df = df[df["keyword"].isin(["#上班打卡", "#下班打卡"])].copy()

    return df

# 获取所有用户姓名
def get_all_user_names():
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT name FROM users;")
            return [row[0] for row in cur.fetchall()]

# 导出打卡记录
def export_excel(start_datetime: datetime, end_datetime: datetime):
    df = _fetch_data(start_datetime, end_datetime)
    if df.empty:
        logging.warning("⚠️ 指定日期内没有数据")
        export_dir = os.path.join(DATA_DIR, f"excel_{start_datetime:%Y-%m-%d}_{end_datetime - pd.Timedelta(seconds=1):%Y-%m-%d}")
        os.makedirs(export_dir, exist_ok=True)
        excel_path = os.path.join(export_dir, f"打卡记录_{start_datetime:%Y-%m-%d}_{end_datetime - pd.Timedelta(seconds=1):%Y-%m-%d}.xlsx")
        with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
            pd.DataFrame(columns=["姓名", "打卡时间", "关键词", "班次", "备注"]).to_excel(writer, sheet_name="空表", index=False)
        return excel_path

    # ======================== 时间处理 ========================
    if pd.api.types.is_datetime64_any_dtype(df["timestamp"]):
        try:
            df["timestamp"] = df["timestamp"].dt.tz_localize(None)
        except AttributeError:
            pass

    df["date"] = df["timestamp"].dt.strftime("%Y-%m-%d")
    start_str = start_datetime.strftime("%Y-%m-%d")
    end_str = (end_datetime - pd.Timedelta(seconds=1)).strftime("%Y-%m-%d")

    export_dir = os.path.join(DATA_DIR, f"excel_{start_str}_{end_str}")
    os.makedirs(export_dir, exist_ok=True)
    excel_path = os.path.join(export_dir, f"打卡记录_{start_str}_{end_str}.xlsx")

    all_user_names = get_all_user_names()

    def format_shift(shift):
        if pd.isna(shift):
            return shift
        shift_text = str(shift)
        if re.search(r'（\d{2}:\d{2}-\d{2}:\d{2}）', shift_text):
            return shift_text
        shift_name = shift_text.split("（")[0]
        if shift_name in get_shift_times_short():
            start, end = get_shift_times_short()[shift_name]
            return f"{shift_text}（{start.strftime('%H:%M')}-{end.strftime('%H:%M')}）"
        return shift_text

    missed_days_count = {u: 0 for u in all_user_names}

    # 过滤掉当天 sheet 的 I班凌晨下班卡（次日）
    i_shift_mask = (
        (df["keyword"] == "#下班打卡") &
        (df["shift"].notna()) &
        (df["shift"].astype(str).str.startswith("I班")) &
        (df["timestamp"].dt.hour < 6)
    )
    cross_df = df[i_shift_mask].copy()
    df = df[~i_shift_mask]
    cross_df["remark"] = cross_df.get("remark", "") + "（次日）"
    cross_df["date"] = (cross_df["timestamp"] - pd.Timedelta(days=1)).dt.strftime("%Y-%m-%d")
    df = pd.concat([df, cross_df], ignore_index=True)

    with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
        sheet_written = False

        for day, group_df in sorted(df.groupby("date"), key=lambda x: x[0], reverse=True):
            group_df = group_df.copy()
            if "remark" not in group_df.columns:
                group_df["remark"] = ""

            # 当日已打上班 / 下班的用户
            checked_users = set(group_df.loc[group_df["keyword"] == "#上班打卡", "name"].unique())
            down_checked_users = set(group_df.loc[group_df["keyword"] == "#下班打卡", "name"].unique())

            missed_users = []
            day_date = datetime.strptime(day, "%Y-%m-%d").date()

            for u in all_user_names:
                if u not in checked_users:
                    missed_users.append(u)
                    missed_days_count[u] += 1
                elif u not in down_checked_users:
                    group_df = pd.concat([
                        group_df,
                        pd.DataFrame([{
                            "name": u,
                            "timestamp": pd.NaT,
                            "keyword": "#下班打卡",
                            "shift": None,
                            "remark": "未打下班卡"
                        }])
                    ], ignore_index=True)

            if missed_users:
                missed_df = pd.DataFrame({
                    "name": missed_users,
                    "timestamp": pd.NaT,
                    "keyword": None,
                    "shift": None,
                    "remark": "休息/缺勤"
                })
                group_df = pd.concat([group_df, missed_df], ignore_index=True)

            # ======================== 迟到/早退/补卡 ========================
            for idx, row in group_df.iterrows():
                shift_val = row["shift"]
                keyword = row["keyword"]
                ts = row["timestamp"]

                if not shift_val or pd.isna(ts):
                    continue

                shift_text = str(shift_val).strip()
                shift_name = re.split(r'[（(]', shift_text)[0]

                if "补卡" in shift_text:
                    group_df.at[idx, "remark"] = "补卡"
                    continue

                if shift_name in get_shift_times_short():
                    start_time, end_time = get_shift_times_short()[shift_name]
                    ts_time = ts.time()
                    tags = []

                    if keyword == "#上班打卡" and _is_late(ts_time, start_time):
                        tags.append(_late_tag(ts_time, start_time))
                    elif keyword == "#下班打卡":
                        if shift_name == "I班":
                            if not (ts.hour == 0):
                                if 15 <= ts.hour <= 23:
                                    tags.append("早退")
                        else:
                            if not (0 <= ts.hour <= 1):
                                if ts_time < end_time:
                                    tags.append("早退")

                    if keyword in ("#上班打卡", "#下班打卡") and not _in_shift_window(ts_time, start_time, end_time):
                        tags.append("签到异常")

                    if tags:
                        group_df.at[idx, "remark"] = "；".join(tags)

            group_df = group_df.sort_values(["name", "timestamp"], na_position="last")
            slim_df = group_df[["name", "timestamp", "keyword", "shift", "remark"]].copy()
            slim_df.columns = ["姓名", "打卡时间", "关键词", "班次", "备注"]

            slim_df["打卡时间"] = slim_df["打卡时间"].apply(lambda x: x.strftime("%H:%M") if pd.notna(x) else "")
            slim_df["班次"] = slim_df["班次"].apply(format_shift)

            sheet_name = day[:31]
            sheet = writer.book.create_sheet(sheet_name)
            headers = ["姓名", "打卡时间", "关键词", "班次", "备注"]
            sheet.append(headers)

            for user, user_df in slim_df.groupby("姓名"):
                for _, row in user_df.iterrows():
                    sheet.append(list(row))
                sheet.append([None] * len(headers))

            sheet_written = True

        if not sheet_written:
            pd.DataFrame(columns=["姓名", "打卡时间", "关键词", "班次", "备注"]).to_excel(writer, sheet_name="空表", index=False)

    # ======================== 样式处理 ========================
    wb = load_workbook(excel_path)
    red_fill = PatternFill(start_color="ffc8c8", end_color="ffc8c8", fill_type="solid")
    yellow_fill = PatternFill(start_color="fff1c8", end_color="fff1c8", fill_type="solid")
    blue_fill_light = PatternFill(start_color="c8eaff", end_color="c8eaff", fill_type="solid")
    purple_fill_light = PatternFill(start_color="E6CCFF", end_color="E6CCFF", fill_type="solid")
    orange_fill_light = PatternFill(start_color="FFDCB0", end_color="FFDCB0", fill_type="solid")
    thin_border = Border(
        left=Side(style="thin", color="000000"),
        right=Side(style="thin", color="000000"),
        top=Side(style="thin", color="000000"),
        bottom=Side(style="thin", color="000000")
    )
    from itertools import cycle
    user_fills = cycle([
        PatternFill(start_color="f9f9f9", end_color="f9f9f9", fill_type="solid"),
        PatternFill(start_color="ffffff", end_color="ffffff", fill_type="solid"),
    ])

    for sheet in wb.worksheets:
        if sheet.title in ["统计", "异常统计"]:
            continue
        current_user = None
        current_fill = next(user_fills)
        for row in sheet.iter_rows(min_row=2):
            if all(cell.value is None for cell in row):
                continue
            name_val = row[0].value
            remark_val = str(row[4].value or "")
            if name_val != current_user:
                current_fill = next(user_fills)
                current_user = name_val
            for cell in row:
                cell.fill = current_fill
            if "迟到" in remark_val or "早退" in remark_val:
                for cell in row[1:]:
                    cell.fill = red_fill
            elif "补卡" in remark_val:
                for cell in row[1:]:
                    cell.fill = yellow_fill
            elif "休息/缺勤" in remark_val:
                for cell in row[1:]:
                    cell.fill = blue_fill_light
            elif "未打下班卡" in remark_val:
                for cell in row[1:]:
                    cell.fill = purple_fill_light
            if "签到异常" in remark_val and "迟到" not in remark_val and "早退" not in remark_val:
                for cell in row[1:]:
                    cell.fill = orange_fill_light

        # 合并姓名列
        name_col = 1
        merge_start = None
        prev_name = None
        for row_idx in range(2, sheet.max_row + 1):
            cell_val = sheet.cell(row=row_idx, column=name_col).value
            if cell_val != prev_name:
                if merge_start and row_idx - merge_start > 1:
                    sheet.merge_cells(
                        start_row=merge_start, start_column=name_col,
                        end_row=row_idx - 1, end_column=name_col
                    )
                merge_start = row_idx
                prev_name = cell_val
        if merge_start and sheet.max_row - merge_start >= 1:
            sheet.merge_cells(
                start_row=merge_start, start_column=name_col,
                end_row=sheet.max_row, end_column=name_col
            )

    # ======================== 异常统计 ========================
    stats = {u: {"休息/缺勤": 0, "迟到<15分钟": 0, "迟到≥15分钟": 0, "早退": 0, "签到异常": 0, "补卡": 0, "未打下班卡": 0} for u in all_user_names}
    for sheet in wb.worksheets:
        if sheet.title in ["统计", "异常统计"]:
            continue
        df_sheet = pd.DataFrame(sheet.values)
        if df_sheet.empty or len(df_sheet.columns) < 5:
            continue
        df_sheet.columns = ["姓名", "打卡时间", "关键词", "班次", "备注"]
        last_name = None
        for i in range(len(df_sheet)):
            if pd.notna(df_sheet.at[i, "姓名"]):
                last_name = df_sheet.at[i, "姓名"]
            elif last_name:
                df_sheet.at[i, "姓名"] = last_name
        df_sheet["备注"] = df_sheet["备注"].astype(str).fillna("")
        for name, g in df_sheet.groupby("姓名"):
            if not name or name not in stats:
                continue
            remarks = g["备注"]
            stats[name]["补卡"] += int(remarks.apply(lambda s: s.count("补卡")).sum())
            stats[name]["迟到<15分钟"] += int(remarks.apply(lambda s: s.count("迟到（<15分钟）")).sum())
            stats[name]["迟到≥15分钟"] += int(remarks.apply(lambda s: s.count("迟到（≥15分钟）")).sum())
            stats[name]["早退"] += int(remarks.apply(lambda s: s.count("早退")).sum())
            stats[name]["签到异常"] += int(remarks.apply(lambda s: s.count("签到异常")).sum())
            stats[name]["休息/缺勤"] += int(remarks.apply(lambda s: s.count("休息/缺勤")).sum())
            stats[name]["未打下班卡"] += int(remarks.apply(lambda s: s.count("未打下班卡")).sum())

    summary_df = pd.DataFrame([
        {
            "姓名": u,
            **v,
            "异常总数": v["迟到<15分钟"] + v["迟到≥15分钟"] + v["早退"] + v["签到异常"] + v["补卡"] + v["未打下班卡"],
        }
        for u, v in stats.items()
    ])
    summary_df = summary_df[
        ["姓名", "休息/缺勤", "迟到<15分钟", "迟到≥15分钟", "早退", "签到异常", "补卡", "未打下班卡", "异常总数"]
    ].sort_values(by="姓名", ascending=True)

    if "统计" in [s.title for s in wb.worksheets]:
        del wb["统计"]
    if "异常统计" in [s.title for s in wb.worksheets]:
        del wb["异常统计"]

    stats_sheet = wb.create_sheet("异常统计", 0)
    headers = ["姓名", "休息/缺勤", "迟到<15分钟", "迟到≥15分钟", "早退", "签到异常", "补卡", "未打下班卡", "异常总数"]
    for r_idx, row in enumerate([headers] + summary_df.values.tolist(), 1):
        for c_idx, value in enumerate(row, 1):
            stats_sheet.cell(row=r_idx, column=c_idx, value=value)
    stats_sheet.freeze_panes = "A2"
    header_font = Font(bold=True)
    center_align = Alignment(horizontal="center")
    highlight_fill = PatternFill(start_color="FFF8B0", end_color="FFF8B0", fill_type="solid")
    stats_sheet.auto_filter.ref = stats_sheet.dimensions
    for cell in stats_sheet[1]:
        cell.font = header_font
        cell.alignment = center_align
    light_red_fill = PatternFill(start_color="FFD6D6", end_color="FFD6D6", fill_type="solid")
    total_col_idx = len(headers)  # 异常总数所在列（1-based）
    for row in stats_sheet.iter_rows(min_row=2):
        try:
            rest_days = int(row[1].value or 0)   # 休息/缺勤在第2列 (索引1)
            if rest_days > 4:
                row[1].fill = light_red_fill
            abnormal_total = int(row[total_col_idx - 1].value or 0)  # 异常总数在最后一列
            if abnormal_total > 2:
                row[total_col_idx - 1].fill = light_red_fill
        except ValueError:
            pass
    desc_text = (
        "【休息/缺勤：没有打卡记录的天数】\n"
        "【迟到<15分钟 / 迟到≥15分钟：按迟到时长分档统计】\n"
        "【签到异常：打卡时间不在班次开始前30分钟至班次结束后30分钟的窗口内】\n"
        "【异常总数：迟到<15分钟+迟到≥15分钟+早退+签到异常+补卡+未打下班卡】"
    )
    start_row = summary_df.shape[0] + 3
    end_row = start_row + 3
    stats_sheet.merge_cells(start_row=start_row, start_column=1, end_row=end_row, end_column=total_col_idx)
    cell = stats_sheet.cell(row=start_row, column=1, value=desc_text)
    cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    cell.fill = PatternFill(fill_type="solid", fgColor="FFFF00")
    cell.font = Font(bold=True, color="000000")

    # ======================== 列宽/边框/筛选 ========================
    for sheet in wb.worksheets:
        sheet.freeze_panes = "A2"
        sheet.auto_filter.ref = sheet.dimensions
        for cell in sheet[1]:
            cell.font = Font(bold=True)
            cell.alignment = Alignment(horizontal="center", vertical="center")
        for col in sheet.columns:
            col_letter = col[0].column_letter
            max_length = max((19 if isinstance(cell.value, datetime) else len(str(cell.value or "")) for cell in col))
            for cell in col:
                cell.alignment = Alignment(horizontal="center", vertical="center")
                cell.border = thin_border
            sheet.column_dimensions[col_letter].width = min(max_length + 8, 30)

    wb.save(excel_path)
    logging.info(f"✅ Excel 导出完成: {excel_path}")
    return excel_path

# 导出个人打卡记录
def export_user_excel(user_name: str, start_datetime: datetime, end_datetime: datetime):
    df = _fetch_data(start_datetime, end_datetime)
    if df.empty:
        logging.warning(f"⚠️ 指定日期内没有 {user_name} 的数据")
        return None

    # 只筛选该用户
    df = df[df["name"] == user_name]
    if df.empty:
        logging.warning(f"⚠️ {user_name} 在指定日期没有考勤记录")
        return None

    # ======================== 时间处理 ========================
    if pd.api.types.is_datetime64_any_dtype(df["timestamp"]):
        try:
            df["timestamp"] = df["timestamp"].dt.tz_localize(None)
        except AttributeError:
            pass

    df["日期"] = df["timestamp"].dt.strftime("%Y-%m-%d")

    def format_shift(shift):
        if pd.isna(shift):
            return shift
        shift_text = str(shift)
        if re.search(r'（\d{2}:\d{2}-\d{2}:\d{2}）', shift_text):
            return shift_text
        shift_name = shift_text.split("（")[0]
        if shift_name in get_shift_times_short():
            start, end = get_shift_times_short()[shift_name]
            return f"{shift_text}（{start.strftime('%H:%M')}-{end.strftime('%H:%M')}）"
        return shift_text

    # ======================== remark 标注逻辑 ========================
    if "remark" not in df.columns:
        df["remark"] = ""

    for idx, row in df.iterrows():
        shift_val = row["shift"]
        keyword = row["keyword"]
        ts = row["timestamp"]

        if not shift_val or pd.isna(ts):
            continue

        shift_text = str(shift_val).strip()
        shift_name = re.split(r'[（(]', shift_text)[0]

        if "补卡" in shift_text:
            df.at[idx, "remark"] = "补卡"
            continue

        if shift_name in get_shift_times_short():
            start_time, end_time = get_shift_times_short()[shift_name]
            ts_time = ts.time()
            tags = []

            if keyword == "#上班打卡" and _is_late(ts_time, start_time):
                tags.append(_late_tag(ts_time, start_time))
            elif keyword == "#下班打卡":
                if shift_name == "I班":
                    if not (ts.hour == 0):
                        if 15 <= ts.hour <= 23:
                            tags.append("早退")
                else:
                    if not (0 <= ts.hour <= 1):
                        if ts_time < end_time:
                            tags.append("早退")

            if keyword in ("#上班打卡", "#下班打卡") and not _in_shift_window(ts_time, start_time, end_time):
                tags.append("签到异常")

            if tags:
                df.at[idx, "remark"] = "；".join(tags)

    # ======================== 处理 I 班跨日下班卡 ========================
    i_shift_mask = (
        (df["keyword"] == "#下班打卡") &
        (df["shift"].notna()) &
        (df["shift"].astype(str).str.startswith("I班")) &
        (df["timestamp"].dt.hour < 6)
    )
    cross_df = df[i_shift_mask].copy()
    df = df[~i_shift_mask]
    cross_df["remark"] = cross_df.get("remark", "") + "（次日）"
    cross_df["日期"] = (cross_df["timestamp"] - pd.Timedelta(days=1)).dt.strftime("%Y-%m-%d")
    df = pd.concat([df, cross_df], ignore_index=True)

    # ======================== 补齐休息/缺勤 ========================
    all_dates = pd.date_range(start_datetime.date(), (end_datetime - timedelta(seconds=1)).date(), freq="D")
    existing_dates = set(df["日期"].unique())
    missing_dates = [d.strftime("%Y-%m-%d") for d in all_dates if d.strftime("%Y-%m-%d") not in existing_dates]

    if missing_dates:
        missed_df = pd.DataFrame({
            "日期": missing_dates,
            "name": user_name,
            "timestamp": pd.NaT,
            "keyword": None,
            "shift": None,
            "remark": "休息/缺勤"
        })
        df = pd.concat([df, missed_df], ignore_index=True)

    # ======================== 补齐未打下班卡 ========================
    unclosed_rows = []
    for day, g in df.groupby("日期"):
        has_up = g["keyword"].eq("#上班打卡").any()
        has_down = g["keyword"].eq("#下班打卡").any()
        if has_up and not has_down:
            unclosed_rows.append({
                "日期": day,
                "name": user_name,
                "timestamp": pd.NaT,
                "keyword": "#下班打卡",
                "shift": None,
                "remark": "未打下班卡"
            })
    if unclosed_rows:
        df = pd.concat([df, pd.DataFrame(unclosed_rows)], ignore_index=True)

    # ======================== 整理数据表 ========================
    slim_df = df[["日期", "name", "timestamp", "keyword", "shift", "remark"]].copy()
    slim_df.columns = ["日期", "姓名", "打卡时间", "关键词", "班次", "备注"]

    slim_df["打卡时间"] = slim_df["打卡时间"].apply(lambda x: x.strftime("%H:%M") if pd.notna(x) else "")
    slim_df["班次"] = slim_df["班次"].apply(format_shift)

    keyword_order = {"#上班打卡": 0, "#下班打卡": 1, None: 2}
    slim_df["kw_order"] = slim_df["关键词"].map(keyword_order).fillna(9)
    slim_df = slim_df.sort_values(["日期", "姓名", "班次", "kw_order", "打卡时间"]).drop(columns=["kw_order"])

    # ======================== 异常统计（单用户总表用） ========================
    remarks_all = slim_df["备注"].astype(str).fillna("")
    user_stats = {
        "休息/缺勤": int(remarks_all.apply(lambda s: s.count("休息/缺勤")).sum()),
        "迟到<15分钟": int(remarks_all.apply(lambda s: s.count("迟到（<15分钟）")).sum()),
        "迟到≥15分钟": int(remarks_all.apply(lambda s: s.count("迟到（≥15分钟）")).sum()),
        "早退": int(remarks_all.apply(lambda s: s.count("早退")).sum()),
        "签到异常": int(remarks_all.apply(lambda s: s.count("签到异常")).sum()),
        "补卡": int(remarks_all.apply(lambda s: s.count("补卡")).sum()),
        "未打下班卡": int(remarks_all.apply(lambda s: s.count("未打下班卡")).sum()),
    }
    user_stats["异常总数"] = (
        user_stats["迟到<15分钟"] + user_stats["迟到≥15分钟"] + user_stats["早退"]
        + user_stats["签到异常"] + user_stats["补卡"] + user_stats["未打下班卡"]
    )

    # ======================== 导出 Excel ========================
    start_str = start_datetime.strftime("%Y-%m-%d")
    end_str = (end_datetime - pd.Timedelta(seconds=1)).strftime("%Y-%m-%d")
    export_dir = os.path.join(DATA_DIR, f"user_excel_{start_str}_{end_str}")
    os.makedirs(export_dir, exist_ok=True)
    file_path = os.path.join(export_dir, f"{user_name}_考勤详情.xlsx")

    wb = Workbook()
    ws = wb.active
    ws.title = f"{user_name}考勤详情"

    # ======================== 样式定义 ========================
    red_fill = PatternFill(start_color="ffc8c8", end_color="ffc8c8", fill_type="solid")
    yellow_fill = PatternFill(start_color="fff1c8", end_color="fff1c8", fill_type="solid")
    blue_fill_light = PatternFill(start_color="c8eaff", end_color="c8eaff", fill_type="solid")
    purple_fill = PatternFill(start_color="e6ccff", end_color="e6ccff", fill_type="solid")
    orange_fill = PatternFill(start_color="ffdcb0", end_color="ffdcb0", fill_type="solid")
    thin_border = Border(
        left=Side(style="thin", color="000000"),
        right=Side(style="thin", color="000000"),
        top=Side(style="thin", color="000000"),
        bottom=Side(style="thin", color="000000")
    )
    center_align = Alignment(horizontal="center", vertical="center")

    from itertools import cycle
    user_fills = cycle([
        PatternFill(start_color="f9f9f9", end_color="f9f9f9", fill_type="solid"),
        PatternFill(start_color="ffffff", end_color="ffffff", fill_type="solid"),
    ])

    # ======================== 异常统计（放在最上方） ========================
    summary_headers = ["休息/缺勤", "迟到<15分钟", "迟到≥15分钟", "早退", "签到异常", "补卡", "未打下班卡", "异常总数"]
    summary_values = [
        user_stats["休息/缺勤"],
        user_stats["迟到<15分钟"],
        user_stats["迟到≥15分钟"],
        user_stats["早退"],
        user_stats["签到异常"],
        user_stats["补卡"],
        user_stats["未打下班卡"],
        user_stats["异常总数"],
    ]

    summary_header_row = 1
    summary_data_row = 2

    for c_idx, text in enumerate(summary_headers, 1):
        cell = ws.cell(row=summary_header_row, column=c_idx, value=text)
        cell.font = Font(bold=True)
        cell.alignment = center_align
        cell.border = thin_border
        cell.fill = blue_fill_light

    for c_idx, value in enumerate(summary_values, 1):
        cell = ws.cell(row=summary_data_row, column=c_idx, value=value)
        cell.alignment = center_align
        cell.border = thin_border

    # ======================== 明细表（空一行后开始，从第2列开始） ========================
    detail_header_row = summary_data_row + 2  # 空一行
    detail_headers = ["日期", "姓名", "打卡时间", "关键词", "班次", "备注"]
    detail_col_offset = 1  # 明细表从第2列（B列）开始

    for c_idx, text in enumerate(detail_headers, 1):
        cell = ws.cell(row=detail_header_row, column=c_idx + detail_col_offset, value=text)
        cell.font = Font(bold=True)
        cell.alignment = center_align

    current_row = detail_header_row + 1
    dates_in_order = slim_df["日期"].drop_duplicates().tolist()
    for i, date_val in enumerate(dates_in_order):
        day_rows = slim_df[slim_df["日期"] == date_val]
        for _, row in day_rows.iterrows():
            for c_idx, value in enumerate(row, 1):
                ws.cell(row=current_row, column=c_idx + detail_col_offset, value=value)
            current_row += 1
        if i != len(dates_in_order) - 1:
            current_row += 1  # 不同日期之间空一行

    detail_last_row = current_row - 1
    detail_first_col_letter = ws.cell(row=1, column=1 + detail_col_offset).column_letter
    detail_last_col_letter = ws.cell(row=1, column=len(detail_headers) + detail_col_offset).column_letter

    current_fill = next(user_fills)
    prev_date = None
    for row in ws.iter_rows(
        min_row=detail_header_row + 1, max_row=detail_last_row,
        min_col=1 + detail_col_offset, max_col=len(detail_headers) + detail_col_offset
    ):
        if all(cell.value is None for cell in row):
            continue
        date_val = row[0].value
        remark_val = str(row[5].value or "")

        if date_val != prev_date:
            current_fill = next(user_fills)
            prev_date = date_val

        for cell in row:
            cell.fill = current_fill
            cell.alignment = center_align
            cell.border = thin_border

        if "迟到" in remark_val or "早退" in remark_val:
            for cell in row[2:]:
                cell.fill = red_fill
        elif "补卡" in remark_val:
            for cell in row[2:]:
                cell.fill = yellow_fill
        elif "休息/缺勤" in remark_val:
            for cell in row[2:]:
                cell.fill = blue_fill_light
        elif "未打下班卡" in remark_val:
            for cell in row[2:]:
                cell.fill = purple_fill

        if "签到异常" in remark_val and "迟到" not in remark_val and "早退" not in remark_val:
            for cell in row[2:]:
                cell.fill = orange_fill

    # ======================== 列宽（首列/末列10，其余20） ========================
    total_columns = max(len(detail_headers) + detail_col_offset, len(summary_headers))
    for col_idx in range(1, total_columns + 1):
        col_letter = ws.cell(row=1, column=col_idx).column_letter
        if col_idx == 1 or col_idx == total_columns:
            ws.column_dimensions[col_letter].width = 10
        else:
            ws.column_dimensions[col_letter].width = 20

    ws.auto_filter.ref = f"{detail_first_col_letter}{detail_header_row}:{detail_last_col_letter}{detail_last_row}"
    ws.freeze_panes = "A3"

    wb.save(file_path)
    logging.info(f"✅ 已导出用户 {user_name} 的考勤详情：{file_path}")
    return file_path
