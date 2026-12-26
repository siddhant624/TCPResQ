# TCPResQ
A fault-tolerant TCP client-server system featuring heartbeat-based failure detection, automatic primary-backup failover, session recovery, and reliable file transfer.
# TCPResQ 🔄
### Fault-Tolerant TCP Client-Server Communication System

**Keeping connections alive, even when servers fail.**

TCPResQ is a Python-based fault-tolerant client-server communication system designed to maintain reliable communication in the presence of server failures. It implements a primary-backup server architecture with heartbeat-based failure detection and automatic failover to ensure communication continuity.

The project explores important concepts in computer networks and distributed systems, including TCP socket programming, fault tolerance, failure detection, server redundancy, and file transfer.

---

## 🚀 Key Features

- **TCP Socket Communication:** Establishes reliable communication between clients and servers using TCP.
- **Heartbeat Monitoring:** Monitors server availability through periodic heartbeat signals.
- **Automatic Failover:** Enables switching from the primary server to the backup server when the primary becomes unavailable.
- **Primary-Backup Architecture:** Uses two server instances to improve service availability.
- **Automatic Reconnection:** Attempts to restore connectivity when communication is interrupted.
- **File Transfer:** Supports client-to-server file transfer.
- **Client-Server Messaging:** Enables communication between clients and servers.
- **Dashboard:** Includes a dashboard component for monitoring the system.

## 🏗️ System Architecture

TCPResQ follows a primary-backup server architecture.

```text
                  +----------------+
                  |     CLIENT     |
                  +----------------+
                          |
                  TCP Connection
                          |
                 +----------------+
                 | PRIMARY SERVER |
                 +----------------+
                          |
                   Failure Detection
                          |
                 +----------------+
                 | BACKUP SERVER  |
                 +----------------+
                          |
                  Service Recovery
```

### Core Components

| Component | Description |
|---|---|
| `client.py` | Handles client-side communication and connection management. |
| `server.py` | Implements the primary and backup server functionality. |
| `protocol.py` | Handles communication protocol definitions and message formatting. |
| `dashboard.py` | Provides the dashboard component. |

## 🛠️ Technologies Used

- Python
- TCP/IP
- Socket Programming
- Multithreading
- JSON
- File Handling
- Client-Server Architecture

## 📂 Project Structure

```text
TCPResQ/
│
├── client.py
├── server.py
├── protocol.py
├── dashboard.py
│
├── README.md
├── LICENSE
└── .gitignore
```

## ⚙️ Installation and Execution

### 1. Clone the repository

```bash
git clone https://github.com/siddhant624/TCPResQ.git
```

### 2. Navigate to the project directory

```bash
cd TCPResQ
```

### 3. Start the Backup Server

Open a terminal:

```bash
python server.py backup
```

### 4. Start the Primary Server

Open another terminal:

```bash
python server.py primary
```

### 5. Start the Client

Open a third terminal:

```bash
python client.py
```

**Note:** Run each component in a separate terminal. The commands above assume the server implementation accepts `primary` and `backup` as command-line arguments.

## 🧪 Failure Recovery Testing

The following scenario demonstrates the intended failover workflow:

1. Start both primary and backup servers.
2. Launch the client.
3. Verify that the client connects to the primary server.
4. Simulate a primary server failure by terminating it.
5. Observe the client's failure detection mechanism.
6. Verify that the client switches to the backup server.
7. Send another message to test communication continuity.

## 🎯 Project Objectives

- Understand TCP socket programming and network communication.
- Implement heartbeat-based failure detection.
- Explore fault tolerance in distributed systems.
- Implement primary-backup server architecture.
- Understand automatic failover and connection recovery.
- Explore reliable file transfer between networked systems.

## 🔮 Future Enhancements

- Support for multiple backup servers.
- Advanced checkpoint-based recovery.
- Improved server synchronization.
- Enhanced monitoring and analytics dashboard.
- Performance benchmarking under simulated network failures.
- Improved security and authentication mechanisms.

## 👨‍💻 Author

**Siddhant Narayana Singh**

GitHub: [@siddhant624](https://github.com/siddhant624)

## 📜 License

This project is licensed under the MIT License. See the `LICENSE` file for details.
