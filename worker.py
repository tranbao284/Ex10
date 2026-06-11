import threading
import time
import socket
import json
import sys
import argparse

def heartbeat_sender(sock, worker_id):
    """Luồng gửi nhịp tim định kỳ"""
    while True:
        try:
            msg = {"type": "HEARTBEAT", "worker_id": worker_id}
            sock.sendall(json.dumps(msg).encode('utf-8'))
            time.sleep(2)
        except:
            break # Thoát nếu mất kết nối

def process_task(task):
    """Hàm giả lập tính toán CPU-intensive"""
    # Ví dụ: Giả lập thời gian chạy từ 2-4 giây tùy theo số lượng input
    print(f"  -> Đang xử lý Task {task['task_id']} ({task['operation']})...")
    time.sleep(3) 
    return f"Done: {task['input']} processed"

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--id', type=int, required=True, help="Worker ID")
    args = parser.parse_args()
    worker_id = args.id

    client_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        client_sock.connect(('127.0.0.1', 5000))
        print(f"Worker {worker_id} đã kết nối tới Master.")
    except ConnectionRefusedError:
        print("Không thể kết nối.")
        sys.exit(1)

    # Đăng ký với Master
    reg_msg = {"type": "REGISTER", "worker_id": worker_id}
    client_sock.sendall(json.dumps(reg_msg).encode('utf-8'))

    # Khởi động luồng Heartbeat
    threading.Thread(target=heartbeat_sender, args=(client_sock, worker_id), daemon=True).start()

    # Luồng chính: Lắng nghe và xử lý Task
    while True:
        try:
            data = client_sock.recv(1024)
            if not data:
                print("Mất kết nối tới Master.")
                break
            
            task = json.loads(data.decode('utf-8'))
            if task.get('type') == 'TASK':
                print(f"Nhận Task {task['task_id']}")
                result = process_task(task)
                
                res_msg = {
                    "type": "RESULT",
                    "task_id": task['task_id'],
                    "output": result
                }
                client_sock.sendall(json.dumps(res_msg).encode('utf-8'))
        except Exception as e:
            print("Lỗi Worker:", e)
            break
