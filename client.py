import socket
import json
import time

if __name__ == "__main__":
    client_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client_sock.connect(('127.0.0.1', 5000))
    print("Client đã kết nối tới Master.")

    # Gửi thử 5 bài toán
    for i in range(1, 6):
        task_msg = {
            "type": "TASK",
            "task_id": i,
            "operation": "factorial",
            "input": i * 1000
        }
        client_sock.sendall(json.dumps(task_msg).encode('utf-8'))
        print(f"Đã gửi Task {i}")
        time.sleep(0.1) # Dừng một chút để Master kịp nhận

    client_sock.close()
    print("Client đã gửi xong và ngắt kết nối.")
