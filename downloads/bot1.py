import os
import json
import asyncio
import yt_dlp
import time
from datetime import datetime
from telegram import Update, ReplyKeyboardMarkup
from telegram.ext import ApplicationBuilder, CommandHandler, MessageHandler, ContextTypes, filters
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict
import socket
import traceback
import queue

TOKEN = "8523423482:AAFaxO0LYW0JPfkMYm0km4xMdgPEuSIr5iY"
ADMIN_ID = 5464983623

DOWNLOAD_FOLDER = "downloads"
USER_DATA_FILE = "user_data.json"

# Cấu hình hiệu suất CAO cho nhiều người dùng
MAX_CONCURRENT_DOWNLOADS = 15      # Số video tải đồng thời TOÀN HỆ THỐNG
MAX_VIDEOS_PER_USER = 100          # Giới hạn video mỗi lần tải
DOWNLOAD_TIMEOUT = 60              # Timeout tải video (giây)
RETRY_COUNT = 2                    # Số lần thử lại
BATCH_SIZE = 10                    # Số video gửi trong 1 batch

# Tạo thư mục
if not os.path.exists(DOWNLOAD_FOLDER):
    os.makedirs(DOWNLOAD_FOLDER)

# Global queues và locks - HỖ TRỢ ĐA USER
user_locks = defaultdict(asyncio.Lock)           # Lock cho từng user riêng biệt
global_download_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)  # Giới hạn tải toàn hệ thống
active_downloads = defaultdict(int)              # Đếm số video đang tải của mỗi user
user_tasks = {}                                   # Lưu tasks đang chạy của user

# Thread pool cho tải video
executor = ThreadPoolExecutor(max_workers=MAX_CONCURRENT_DOWNLOADS * 2)

menu = [
    ["📥 Tải video TikTok"],
    ["👤 Tải 100 video từ username"],
    ["📊 Thống kê"],
    ["ℹ️ Hướng dẫn"]
]

keyboard = ReplyKeyboardMarkup(menu, resize_keyboard=True)


# ===== QUẢN LÝ NGƯỜI DÙNG =====
def load_user_data():
    if os.path.exists(USER_DATA_FILE):
        with open(USER_DATA_FILE, 'r', encoding='utf-8') as f:
            return json.load(f)
    return {"users": {}, "total_users": 0, "total_requests": 0, "total_downloads": 0}

def save_user_data(data):
    with open(USER_DATA_FILE, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

def update_user(user_id, username, first_name, last_name):
    data = load_user_data()
    user_id_str = str(user_id)
    
    if user_id_str not in data["users"]:
        data["total_users"] += 1
        data["users"][user_id_str] = {
            "username": username,
            "first_name": first_name,
            "last_name": last_name,
            "first_seen": str(datetime.now()),
            "total_downloads": 0,
            "last_active": str(datetime.now())
        }
    else:
        data["users"][user_id_str]["last_active"] = str(datetime.now())
        if username:
            data["users"][user_id_str]["username"] = username
    
    data["total_requests"] = data.get("total_requests", 0) + 1
    save_user_data(data)
    return data["total_users"]

def update_download_stats(user_id, count=1):
    data = load_user_data()
    user_id_str = str(user_id)
    
    if user_id_str in data["users"]:
        data["users"][user_id_str]["total_downloads"] = data["users"][user_id_str].get("total_downloads", 0) + count
    
    data["total_downloads"] = data.get("total_downloads", 0) + count
    save_user_data(data)


# ===== DOWNLOAD VIDEO TỐI ƯU =====
async def download_video_async(url, user_id, video_index, total_videos):
    """Tải video với cơ chế retry và timeout - KHÔNG BLOCK USER KHÁC"""
    async with global_download_semaphore:  # Chỉ giới hạn tải toàn hệ thống
        try:
            # Cập nhật số lượng đang tải của user
            active_downloads[user_id] += 1
            
            ydl_opts = {
                "format": "best[ext=mp4]/best",
                "outtmpl": f"{DOWNLOAD_FOLDER}/%(id)s.%(ext)s",
                "quiet": True,
                "no_warnings": True,
                "extract_flat": False,
                "ignoreerrors": True,
                "socket_timeout": DOWNLOAD_TIMEOUT,
                "retries": RETRY_COUNT,
                "fragment_retries": RETRY_COUNT,
                "continuedl": True,
                "http_headers": {
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Language": "en-us,en;q=0.5",
                }
            }
            
            loop = asyncio.get_event_loop()
            
            def download():
                try:
                    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                        info = ydl.extract_info(url, download=True)
                        filename = ydl.prepare_filename(info)
                        
                        if os.path.exists(filename):
                            return filename
                        
                        base, _ = os.path.splitext(filename)
                        for ext in ['.mp4', '.webm', '.mkv']:
                            test_file = base + ext
                            if os.path.exists(test_file):
                                return test_file
                        return None
                except Exception as e:
                    return None
            
            filename = await loop.run_in_executor(executor, download)
            
            if filename and os.path.exists(filename):
                return filename
            return None
            
        except Exception as e:
            print(f"Lỗi tải video {url}: {str(e)}")
            return None
        finally:
            active_downloads[user_id] -= 1
            if active_downloads[user_id] == 0:
                del active_downloads[user_id]


# ===== LẤY VIDEO USERNAME NHANH =====
async def get_user_videos_fast(username, limit=MAX_VIDEOS_PER_USER):
    """Lấy danh sách video nhanh từ username"""
    username = username.replace("@", "").strip()
    
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "extract_flat": True,
        "ignoreerrors": True,
        "socket_timeout": 30,
        "retries": 2,
        "playlistend": limit,
    }
    
    videos = []
    
    try:
        url = f"https://www.tiktok.com/@{username}"
        
        loop = asyncio.get_event_loop()
        
        def extract():
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                return ydl.extract_info(url, download=False)
        
        info = await loop.run_in_executor(executor, extract)
        
        if info and "entries" in info:
            for entry in info["entries"]:
                if entry and entry.get("id"):
                    video_url = f"https://www.tiktok.com/@{username}/video/{entry['id']}"
                    videos.append(video_url)
                    
                    if len(videos) >= limit:
                        break
                            
    except Exception as e:
        print(f"Lỗi lấy danh sách video: {e}")
    
    return videos


# ===== GỬI VÀ XÓA FILE =====
async def send_and_delete_video(update, file_path, caption="", retry=0):
    """Gửi video và xóa file ngay sau khi gửi"""
    try:
        if not os.path.exists(file_path):
            return False
        
        with open(file_path, "rb") as video_file:
            await update.message.reply_video(
                video=video_file,
                caption=caption,
                read_timeout=60,
                write_timeout=60,
                connect_timeout=60
            )
        
        # Xóa file NGAY LẬP TỨC sau khi gửi
        os.remove(file_path)
        return True
        
    except Exception as e:
        print(f"Lỗi gửi video: {e}")
        if retry < 2:
            await asyncio.sleep(1)
            return await send_and_delete_video(update, file_path, caption, retry + 1)
        else:
            # Vẫn xóa file nếu có lỗi để tránh rác
            if os.path.exists(file_path):
                try:
                    os.remove(file_path)
                except:
                    pass
            return False


# ===== XỬ LÝ TẢI NHIỀU VIDEO CHO 1 USER =====
async def process_user_videos(videos, update, user_id, status_msg):
    """Xử lý tải video cho 1 user - CHẠY SONG SONG VỚI USER KHÁC"""
    completed = 0
    failed = 0
    total = len(videos)
    
    # Tạo queue cho các task tải
    download_tasks = []
    
    # Tạo tất cả các task tải video
    for i, video_url in enumerate(videos):
        task = asyncio.create_task(
            download_video_async(video_url, user_id, i + 1, total)
        )
        download_tasks.append(task)
    
    # Xử lý kết quả khi có video hoàn thành
    for i, task in enumerate(asyncio.as_completed(download_tasks), 1):
        try:
            file_path = await task
            
            if file_path:
                # Gửi video và xóa ngay
                success = await send_and_delete_video(
                    update, 
                    file_path, 
                    f"🎬 Video {completed + 1}/{total}"
                )
                
                if success:
                    completed += 1
                    update_download_stats(user_id)
                else:
                    failed += 1
            else:
                failed += 1
            
            # Cập nhật trạng thái mỗi 5 video hoặc khi hoàn thành
            if i % 5 == 0 or i == total:
                try:
                    await status_msg.edit_text(
                        f"⏳ Đang tải... ({i}/{total})\n"
                        f"✅ Thành công: {completed}\n"
                        f"❌ Thất bại: {failed}\n"
                        f"⚡ Đang tải: {active_downloads[user_id]}/{MAX_CONCURRENT_DOWNLOADS}\n"
                        f"👥 Đang xử lý: {len(user_locks)} user"
                    )
                except:
                    pass
                
        except Exception as e:
            print(f"Lỗi xử lý video: {e}")
            failed += 1
    
    return completed, failed


# ===== START =====
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    total_users = update_user(user.id, user.username, user.first_name, user.last_name)
    context.user_data.clear()
    
    welcome_text = (
        f"🤖 BOT TẢI VIDEO TIKTOK - ĐA NGƯỜI DÙNG\n\n"
        f"⚡ Hỗ trợ nhiều người tải cùng lúc\n"
        f"🎬 Mỗi lần tải tối đa {MAX_VIDEOS_PER_USER} video\n"
        f"🚀 Tốc độ: {MAX_CONCURRENT_DOWNLOADS} video/giây\n\n"
        f"Chọn chức năng:"
    )
    
    if user.id == ADMIN_ID:
        data = load_user_data()
        welcome_text += f"\n\n👑 ADMIN MODE\n📊 Users: {data['total_users']}\n📥 Downloads: {data['total_downloads']}\n🔄 Đang tải: {len(active_downloads)} user"
    
    await update.message.reply_text(welcome_text, reply_markup=keyboard)


# ===== HANDLE - XỬ LÝ ĐA USER SONG SONG =====
async def handle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Xử lý message - MỖI USER CHẠY ĐỘC LẬP"""
    user = update.effective_user
    user_id = user.id
    text = update.message.text.strip()
    
    # Cập nhật thông tin user
    update_user(user_id, user.username, user.first_name, user.last_name)
    
    # Dùng lock cho từng user để tránh xung đột DỮ LIỆU của user đó
    # nhưng các user KHÁC vẫn chạy SONG SONG
    async with user_locks[user_id]:
        try:
            # Xóa mode cũ nếu chọn menu
            if text in ["📥 Tải video TikTok", "👤 Tải 100 video từ username", "ℹ️ Hướng dẫn", "📊 Thống kê"]:
                context.user_data.clear()
            
            # ADMIN: Thống kê
            if text == "📊 Thống kê":
                if user_id == ADMIN_ID:
                    data = load_user_data()
                    
                    stats_text = f"📊 THỐNG KÊ HỆ THỐNG\n\n"
                    stats_text += f"👥 NGƯỜI DÙNG:\n"
                    stats_text += f"• Tổng số: {data['total_users']}\n"
                    stats_text += f"• Đang xử lý: {len(user_locks)} user\n"
                    stats_text += f"• Đang tải video: {len(active_downloads)} user\n"
                    stats_text += f"• Tổng requests: {data['total_requests']}\n"
                    stats_text += f"• Tổng downloads: {data['total_downloads']}\n\n"
                    
                    stats_text += f"⚙️ CẤU HÌNH:\n"
                    stats_text += f"• Tải đồng thời: {MAX_CONCURRENT_DOWNLOADS} video\n"
                    stats_text += f"• Giới hạn: {MAX_VIDEOS_PER_USER} video/user\n\n"
                    
                    # Top 10 người dùng
                    stats_text += f"🏆 TOP 10 NGƯỜI DÙNG TÍCH CỰC:\n"
                    users_list = []
                    for uid, info in data["users"].items():
                        users_list.append((info.get("total_downloads", 0), uid, info))
                    users_list.sort(reverse=True)
                    
                    for i, (downloads, uid, info) in enumerate(users_list[:10], 1):
                        username = info.get('username', 'N/A')
                        stats_text += f"{i}. {username}: {downloads} video\n"
                    
                    await update.message.reply_text(stats_text)
                else:
                    await update.message.reply_text("❌ Bạn không có quyền!")
                return
            
            # Tải video đơn
            if text == "📥 Tải video TikTok":
                context.user_data["mode"] = "video"
                await update.message.reply_text("📎 Gửi link video TikTok")
                return
            
            # Tải video từ username
            if text == "👤 Tải 100 video từ username":
                context.user_data["mode"] = "username"
                await update.message.reply_text(
                    f"👤 Gửi username TikTok\n"
                    f"Ví dụ: lingemyeeu.19\n\n"
                    f"⚡ Bot sẽ tải tối đa {MAX_VIDEOS_PER_USER} video\n"
                    f"🚀 Hệ thống đang sẵn sàng phục vụ nhiều người cùng lúc"
                )
                return
            
            # Hướng dẫn
            if text == "ℹ️ Hướng dẫn":
                await update.message.reply_text(
                    f"🤖 HƯỚNG DẪN SỬ DỤNG\n\n"
                    f"1️⃣ Tải video đơn:\n"
                    f"   • Bấm '📥 Tải video TikTok'\n"
                    f"   • Gửi link video\n\n"
                    f"2️⃣ Tải nhiều video:\n"
                    f"   • Bấm '👤 Tải 100 video từ username'\n"
                    f"   • Gửi username (không cần @)\n\n"
                    f"⚡ TÍNH NĂNG VƯỢT TRỘI:\n"
                    f"   • ✅ Hỗ trợ NHIỀU người dùng cùng lúc\n"
                    f"   • ✅ Tải {MAX_CONCURRENT_DOWNLOADS} video đồng thời\n"
                    f"   • ✅ Tự động xóa file sau khi gửi\n"
                    f"   • ✅ Không giới hạn số lượng tải\n"
                    f"   • ✅ Xử lý nhanh, không chờ đợi\n\n"
                    f"💡 Mẹo: Có thể gửi nhiều lệnh cùng lúc mà không bị delay"
                )
                return
            
            mode = context.user_data.get("mode")
            
            # XỬ LÝ TẢI VIDEO ĐƠN
            if mode == "video":
                if not text.startswith("http"):
                    await update.message.reply_text("❌ Vui lòng gửi link hợp lệ!")
                    return
                
                msg = await update.message.reply_text("⏳ Đang tải video...")
                
                file_path = await download_video_async(text, user_id, 1, 1)
                
                if file_path:
                    success = await send_and_delete_video(update, file_path, "✅ Tải thành công!")
                    if success:
                        await msg.delete()
                        update_download_stats(user_id)
                    else:
                        await msg.edit_text("❌ Lỗi khi gửi video!")
                else:
                    await msg.edit_text("❌ Không thể tải video. Vui lòng kiểm tra lại link!")
                
                context.user_data.clear()
                return
            
            # XỬ LÝ TẢI NHIỀU VIDEO - 100 VIDEO
            if mode == "username":
                status_msg = await update.message.reply_text("🔎 Đang lấy danh sách video...")
                
                # Lấy danh sách video
                videos = await get_user_videos_fast(text, MAX_VIDEOS_PER_USER)
                
                if not videos:
                    await status_msg.edit_text(
                        "❌ Không tìm thấy video!\n\n"
                        "Nguyên nhân:\n"
                        "• Username không chính xác\n"
                        "• Tài khoản ở chế độ riêng tư\n"
                        "• Không có video nào\n"
                        "• TikTok đang giới hạn"
                    )
                    context.user_data.clear()
                    return
                
                await status_msg.edit_text(
                    f"📹 Tìm thấy {len(videos)} video\n"
                    f"⚡ Bắt đầu tải với {MAX_CONCURRENT_DOWNLOADS} luồng...\n"
                    f"⏳ Dự kiến: ~{len(videos) // MAX_CONCURRENT_DOWNLOADS + 1} phút\n"
                    f"👥 Hệ thống: {len(user_locks)} user đang xử lý\n\n"
                    f"✅ Video sẽ được gửi tự động khi tải xong"
                )
                
                # Tải và gửi video (chạy song song với user khác)
                completed, failed = await process_user_videos(
                    videos, update, user_id, status_msg
                )
                
                # Kết quả
                result_msg = f"✅ HOÀN THÀNH!\n\n"
                result_msg += f"📊 KẾT QUẢ:\n"
                result_msg += f"• Thành công: {completed}/{len(videos)}\n"
                result_msg += f"• Thất bại: {failed}\n"
                result_msg += f"• Tỷ lệ: {completed*100//len(videos)}%\n\n"
                result_msg += f"💾 Tất cả file đã được xóa khỏi server"
                
                await status_msg.edit_text(result_msg)
                
                context.user_data.clear()
                return
            
        except Exception as e:
            error_msg = str(e)
            print(f"Lỗi xử lý user {user_id}: {error_msg}")
            print(traceback.format_exc())
            
            await update.message.reply_text(f"❌ Lỗi: {error_msg[:200]}")
            context.user_data.clear()


# ===== CLEANUP TASK =====
async def cleanup_task():
    """Dọn dẹp file cũ mỗi 30 phút"""
    while True:
        try:
            now = time.time()
            deleted = 0
            for filename in os.listdir(DOWNLOAD_FOLDER):
                filepath = os.path.join(DOWNLOAD_FOLDER, filename)
                if os.path.isfile(filepath):
                    file_age = now - os.path.getmtime(filepath)
                    if file_age > 1800:  # 30 phút
                        os.remove(filepath)
                        deleted += 1
            
            if deleted > 0:
                print(f"🧹 Đã xóa {deleted} file cũ")
            
            await asyncio.sleep(1800)
        except Exception as e:
            print(f"Lỗi cleanup: {e}")
            await asyncio.sleep(1800)


# ===== MONITOR TASK =====
async def monitor_task():
    """Giám sát hệ thống"""
    while True:
        try:
            if len(user_locks) > 0:
                print(f"📊 Monitor: {len(user_locks)} users đang xử lý | {len(active_downloads)} users đang tải | Semaphore: {MAX_CONCURRENT_DOWNLOADS - global_download_semaphore._value}/{MAX_CONCURRENT_DOWNLOADS}")
            await asyncio.sleep(30)
        except:
            await asyncio.sleep(30)


# ===== MAIN =====
if __name__ == "__main__":
    # Tăng timeout
    socket.setdefaulttimeout(60)
    
    # Tạo application
    app = ApplicationBuilder().token(TOKEN).build()
    
    # Thêm handlers
    app.add_handler(CommandHandler("start", start))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle))
    
    # Chạy các task nền
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.create_task(cleanup_task())
    loop.create_task(monitor_task())
    
    print("="*70)
    print("🤖 BOT TẢI VIDEO TIKTOK - HỖ TRỢ ĐA NGƯỜI DÙNG")
    print("="*70)
    print(f"👑 Admin ID: {ADMIN_ID}")
    print(f"⚡ Tải đồng thời: {MAX_CONCURRENT_DOWNLOADS} video/system")
    print(f"👥 Xử lý đồng thời: KHÔNG GIỚI HẠN users")
    print(f"🎬 Giới hạn/user: {MAX_VIDEOS_PER_USER} video/lần")
    print(f"📁 Thư mục: {DOWNLOAD_FOLDER}")
    print(f"🗑️ Xóa file sau khi gửi: BẬT")
    print(f"🔄 Dọn dẹp file cũ: Mỗi 30 phút")
    print("="*70)
    print("🚀 BOT ĐANG CHẠY - SẴN SÀNG PHỤC VỤ NHIỀU NGƯỜI DÙNG")
    print("💡 Có thể tải 100 video cùng lúc cho nhiều user khác nhau")
    print("="*70)
    
    # Chạy bot
    app.run_polling()