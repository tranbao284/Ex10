import threading
import time
import socket
import json

# --- Cấu trúc dữ liệu dùng chung ---
worker_table = {}  # {worker_id: {'conn': socket, 'status': 'Alive', 'last_heartbeat': time.time(), 'load': 0}}
task_queue = []    # Hàng đợi chứa các task (dạng dict)
running_tasks = {} # {task_id: {'worker_id': id, 'task_data': dict}}

data_lock = threading.Lock()

def handle_client(conn, addr):
    """Luồng xử lý thông điệp từ Client hoặc Worker"""
    while True:
        try:
            data = conn.recv(1024)
            if not data:
                break
            msg = json.loads(data.decode('utf-8'))
            
            with data_lock:
                if msg['type'] == 'REGISTER':
                    wid = msg['worker_id']
                    worker_table[wid] = {'conn': conn, 'status': 'Alive', 'last_heartbeat': time.time(), 'load': 0}
                    print(f"[MASTER] Worker {wid} đã đăng ký.")
                
                elif msg['type'] == 'HEARTBEAT':
                    wid = msg['worker_id']
                    if wid in worker_table:
                        worker_table[wid]['last_heartbeat'] = time.time()
                        worker_table[wid]['status'] = 'Alive'
                
                elif msg['type'] == 'TASK':
                    task_queue.append(msg)
                    print(f"[MASTER] Đã nhận Task {msg['task_id']} vào hàng đợi.")
                
                elif msg['type'] == 'RESULT':
                    tid = msg['task_id']
                    wid = running_tasks.get(tid, {}).get('worker_id')
                    if wid and wid in worker_table:
                        worker_table[wid]['load'] -= 1
                        del running_tasks[tid]
                        print(f"[MASTER] Nhận kết quả Task {tid} từ Worker {wid}: {msg['output']}")
                        
        except Exception as e:
            break
    conn.close()

def scheduler_thread():
    """Luồng Lập lịch (Least Loaded)"""
    while True:
        with data_lock:
            if task_queue:
                # Tìm các worker đang Alive
                alive_workers = [wid for wid, info in worker_table.items() if info['status'] == 'Alive']
                if alive_workers:
                    # Chọn worker có load nhỏ nhất (Least Loaded)
                    chosen_worker = min(alive_workers, key=lambda w: worker_table[w]['load'])
                    
                    task = task_queue.pop(0)
                    running_tasks[task['task_id']] = {'worker_id': chosen_worker, 'task_data': task}
                    worker_table[chosen_worker]['load'] += 1
                    
                    # Gửi task cho worker
                    try:
                        conn = worker_table[chosen_worker]['conn']
                        conn.sendall(json.dumps(task).encode('utf-8'))
                        print(f"[SCHEDULER] Giao Task {task['task_id']} cho Worker {chosen_worker}")
                    except:
                        # Gửi thất bại, ném task lại vào hàng đợi
                        task_queue.insert(0, task)
                        worker_table[chosen_worker]['load'] -= 1
                        del running_tasks[task['task_id']]
        time.sleep(0.5)

def monitor_thread():
    """Luồng theo dõi lỗi (Failure Detection)"""
    while True:
        current_time = time.time()
        with data_lock:
            for wid, info in list(worker_table.items()):
                if info['status'] == 'Alive' and (current_time - info['last_heartbeat'] > 6):
                    print(f"[MONITOR] Phát hiện Worker {wid} đã CHẾT! Tiến hành phục hồi...")
                    info['status'] = 'FAILED'
                    
                    # Khôi phục: Tìm các task worker này đang chạy và ném lại vào queue
                    for tid, t_info in list(running_tasks.items()):
                        if t_info['worker_id'] == wid:
                            print(f"[RECOVERY] Ném Task {tid} trở lại hàng đợi.")
                            task_queue.append(t_info['task_data'])
                            del running_tasks[tid]
        time.sleep(2)

if __name__ == "__main__":
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(('127.0.0.1', 5000))
    server.listen(5)
    print("Master đang chạy ở port 5000...")

    threading.Thread(target=scheduler_thread, daemon=True).start()
    threading.Thread(target=monitor_thread, daemon=True).start()

    while True:
        conn, addr = server.accept()
        threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()
