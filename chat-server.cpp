#include <iostream>
#include <vector>
#include <string>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <unordered_map>
#include <unordered_set>
#include <atomic>
#include <chrono>
#include <memory>
#include <sstream>
#include <fstream>
#include <algorithm>

// Network includes
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <poll.h>

// Performance monitoring
struct PerformanceMetrics {
    std::atomic<uint64_t> total_connections{0};
    std::atomic<uint64_t> active_connections{0};
    std::atomic<uint64_t> messages_sent{0};
    std::atomic<uint64_t> http_requests{0};
    std::atomic<uint64_t> total_latency_us{0};
    std::atomic<uint64_t> latency_samples{0};
    
    double get_avg_latency_ms() const {
        uint64_t samples = latency_samples.load();
        return samples > 0 ? (total_latency_us.load() / (double)samples) / 1000.0 : 0.0;
    }
};

// Lock-free queue for high-performance message passing
template<typename T>
class LockFreeQueue {
private:
    struct Node {
        std::atomic<T*> data{nullptr};
        std::atomic<Node*> next{nullptr};
    };
    
    std::atomic<Node*> head{new Node};
    std::atomic<Node*> tail{head.load()};
    
public:
    ~LockFreeQueue() {
        while (Node* old_head = head.load()) {
            head.store(old_head->next);
            delete old_head;
        }
    }
    
    void enqueue(T item) {
        Node* new_node = new Node;
        T* data = new T(std::move(item));
        new_node->data.store(data);
        
        Node* prev_tail = tail.exchange(new_node);
        prev_tail->next.store(new_node);
    }
    
    bool dequeue(T& result) {
        Node* head_node = head.load();
        Node* next = head_node->next.load();
        
        if (next == nullptr) {
            return false;
        }
        
        T* data = next->data.load();
        if (data == nullptr) {
            return false;
        }
        
        result = *data;
        delete data;
        head.store(next);
        delete head_node;
        return true;
    }
};

// Message structure for chat
struct ChatMessage {
    int client_fd;
    std::string username;
    std::string content;
    std::chrono::high_resolution_clock::time_point timestamp;
    
    ChatMessage() = default;
    ChatMessage(int fd, const std::string& user, const std::string& msg) 
        : client_fd(fd), username(user), content(msg), 
          timestamp(std::chrono::high_resolution_clock::now()) {}
};

// HTTP Request structure
struct HttpRequest {
    int client_fd;
    std::string method;
    std::string path;
    std::string body;
    std::unordered_map<std::string, std::string> headers;
    std::chrono::high_resolution_clock::time_point timestamp;
};

// Client connection info
struct ClientInfo {
    int fd;
    std::string username;
    std::chrono::high_resolution_clock::time_point connect_time;
    std::atomic<bool> is_active{true};
    
    ClientInfo(int socket_fd) : fd(socket_fd), connect_time(std::chrono::high_resolution_clock::now()) {}
};

// Thread pool for handling connections
class ThreadPool {
private:
    std::vector<std::thread> workers;
    std::queue<std::function<void()>> tasks;
    std::mutex queue_mutex;
    std::condition_variable condition;
    std::atomic<bool> stop{false};
    
public:
    ThreadPool(size_t num_threads) {
        for (size_t i = 0; i < num_threads; ++i) {
            workers.emplace_back([this] {
                while (true) {
                    std::function<void()> task;
                    {
                        std::unique_lock<std::mutex> lock(queue_mutex);
                        condition.wait(lock, [this] { return stop.load() || !tasks.empty(); });
                        
                        if (stop.load() && tasks.empty()) return;
                        
                        task = std::move(tasks.front());
                        tasks.pop();
                    }
                    task();
                }
            });
        }
    }
    
    template<class F>
    void enqueue(F&& f) {
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            if (stop.load()) return;
            tasks.emplace(std::forward<F>(f));
        }
        condition.notify_one();
    }
    
    ~ThreadPool() {
        stop = true;
        condition.notify_all();
        for (std::thread& worker : workers) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }
};

// In-memory message store (simulating SQL persistence)
class MessageStore {
private:
    std::vector<ChatMessage> messages;
    std::mutex store_mutex;
    
public:
    void store_message(const ChatMessage& msg) {
        std::lock_guard<std::mutex> lock(store_mutex);
        messages.push_back(msg);
        
        // Keep only last 1000 messages for memory efficiency
        if (messages.size() > 1000) {
            messages.erase(messages.begin());
        }
    }
    
    std::vector<ChatMessage> get_recent_messages(size_t count = 50) {
        std::lock_guard<std::mutex> lock(store_mutex);
        size_t start = messages.size() > count ? messages.size() - count : 0;
        return std::vector<ChatMessage>(messages.begin() + start, messages.end());
    }
};

// Main server class
class ChatWebServer {
private:
    static constexpr int CHAT_PORT = 8080;
    static constexpr int HTTP_PORT = 8081;
    static constexpr int MAX_CONNECTIONS = 1000;
    static constexpr int THREAD_POOL_SIZE = 16;
    
    int chat_socket_fd;
    int http_socket_fd;
    std::unique_ptr<ThreadPool> thread_pool;
    
    // Connection management
    std::unordered_map<int, std::unique_ptr<ClientInfo>> clients;
    std::mutex clients_mutex;
    
    // Message handling
    LockFreeQueue<ChatMessage> message_queue;
    std::unique_ptr<MessageStore> message_store;
    
    // Performance metrics
    PerformanceMetrics metrics;
    
    // Server state
    std::atomic<bool> running{true};
    
public:
    ChatWebServer() : thread_pool(std::make_unique<ThreadPool>(THREAD_POOL_SIZE)),
                      message_store(std::make_unique<MessageStore>()) {
        setup_sockets();
    }
    
    ~ChatWebServer() {
        shutdown();
    }
    
    void setup_sockets() {
        // Setup chat server socket
        chat_socket_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (chat_socket_fd < 0) {
            throw std::runtime_error("Failed to create chat socket");
        }
        
        int opt = 1;
        setsockopt(chat_socket_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        
        sockaddr_in chat_addr{};
        chat_addr.sin_family = AF_INET;
        chat_addr.sin_addr.s_addr = INADDR_ANY;
        chat_addr.sin_port = htons(CHAT_PORT);
        
        if (bind(chat_socket_fd, (struct sockaddr*)&chat_addr, sizeof(chat_addr)) < 0) {
            throw std::runtime_error("Failed to bind chat socket");
        }
        
        if (listen(chat_socket_fd, MAX_CONNECTIONS) < 0) {
            throw std::runtime_error("Failed to listen on chat socket");
        }
        
        // Setup HTTP server socket
        http_socket_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (http_socket_fd < 0) {
            throw std::runtime_error("Failed to create HTTP socket");
        }
        
        setsockopt(http_socket_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        
        sockaddr_in http_addr{};
        http_addr.sin_family = AF_INET;
        http_addr.sin_addr.s_addr = INADDR_ANY;
        http_addr.sin_port = htons(HTTP_PORT);
        
        if (bind(http_socket_fd, (struct sockaddr*)&http_addr, sizeof(http_addr)) < 0) {
            throw std::runtime_error("Failed to bind HTTP socket");
        }
        
        if (listen(http_socket_fd, MAX_CONNECTIONS) < 0) {
            throw std::runtime_error("Failed to listen on HTTP socket");
        }
        
        std::cout << "Chat server listening on port " << CHAT_PORT << std::endl;
        std::cout << "HTTP server listening on port " << HTTP_PORT << std::endl;
    }
    
    void run() {
        // Start message broadcaster thread
        std::thread broadcaster(&ChatWebServer::message_broadcaster, this);
        
        // Start metrics reporter thread
        std::thread metrics_reporter(&ChatWebServer::report_metrics, this);
        
        // Start connection acceptor threads
        std::thread chat_acceptor(&ChatWebServer::accept_chat_connections, this);
        std::thread http_acceptor(&ChatWebServer::accept_http_connections, this);
        
        std::cout << "Server started with " << THREAD_POOL_SIZE << " worker threads" << std::endl;
        std::cout << "Performance optimized for multi-core systems" << std::endl;
        
        // Keep main thread alive
        while (running.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
        
        // Cleanup
        broadcaster.join();
        metrics_reporter.join();
        chat_acceptor.join();
        http_acceptor.join();
    }
    
private:
    void accept_chat_connections() {
        while (running.load()) {
            sockaddr_in client_addr{};
            socklen_t client_len = sizeof(client_addr);
            
            int client_fd = accept(chat_socket_fd, (struct sockaddr*)&client_addr, &client_len);
            if (client_fd < 0) {
                if (running.load()) {
                    std::cerr << "Failed to accept chat connection" << std::endl;
                }
                continue;
            }
            
            metrics.total_connections++;
            metrics.active_connections++;
            
            // Add client to connection map
            {
                std::lock_guard<std::mutex> lock(clients_mutex);
                clients[client_fd] = std::make_unique<ClientInfo>(client_fd);
            }
            
            // Handle client in thread pool
            thread_pool->enqueue([this, client_fd]() {
                handle_chat_client(client_fd);
            });
        }
    }
    
    void accept_http_connections() {
        while (running.load()) {
            sockaddr_in client_addr{};
            socklen_t client_len = sizeof(client_addr);
            
            int client_fd = accept(http_socket_fd, (struct sockaddr*)&client_addr, &client_len);
            if (client_fd < 0) {
                if (running.load()) {
                    std::cerr << "Failed to accept HTTP connection" << std::endl;
                }
                continue;
            }
            
            metrics.http_requests++;
            
            // Handle HTTP request in thread pool
            thread_pool->enqueue([this, client_fd]() {
                handle_http_client(client_fd);
            });
        }
    }
    
    void handle_chat_client(int client_fd) {
        auto start_time = std::chrono::high_resolution_clock::now();
        
        char buffer[1024];
        std::string client_data;
        
        // Send welcome message
        std::string welcome = "Welcome to the chat server! Please enter your username:\n";
        send(client_fd, welcome.c_str(), welcome.length(), 0);
        
        // Get username
        ssize_t bytes_received = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
        if (bytes_received <= 0) {
            cleanup_client(client_fd);
            return;
        }
        
        buffer[bytes_received] = '\0';
        std::string username = std::string(buffer);
        username.erase(std::remove(username.begin(), username.end(), '\n'), username.end());
        username.erase(std::remove(username.begin(), username.end(), '\r'), username.end());
        
        // Update client info
        {
            std::lock_guard<std::mutex> lock(clients_mutex);
            if (clients.find(client_fd) != clients.end()) {
                clients[client_fd]->username = username;
            }
        }
        
        std::string join_msg = username + " has joined the chat!\n";
        broadcast_message(ChatMessage(-1, "System", join_msg));
        
        // Handle messages
        while (running.load()) {
            bytes_received = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
            if (bytes_received <= 0) {
                break;
            }
            
            buffer[bytes_received] = '\0';
            std::string message = std::string(buffer);
            message.erase(std::remove(message.begin(), message.end(), '\n'), message.end());
            message.erase(std::remove(message.begin(), message.end(), '\r'), message.end());
            
            if (!message.empty()) {
                ChatMessage chat_msg(client_fd, username, message);
                message_queue.enqueue(chat_msg);
                message_store->store_message(chat_msg);
                
                // Update latency metrics
                auto now = std::chrono::high_resolution_clock::now();
                auto latency = std::chrono::duration_cast<std::chrono::microseconds>(now - start_time);
                metrics.total_latency_us += latency.count();
                metrics.latency_samples++;
                
                start_time = now; // Reset for next message
            }
        }
        
        std::string leave_msg = username + " has left the chat!\n";
        broadcast_message(ChatMessage(-1, "System", leave_msg));
        
        cleanup_client(client_fd);
    }
    
    void handle_http_client(int client_fd) {
        char buffer[4096];
        ssize_t bytes_received = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
        
        if (bytes_received <= 0) {
            close(client_fd);
            return;
        }
        
        buffer[bytes_received] = '\0';
        HttpRequest request = parse_http_request(client_fd, std::string(buffer));
        
        std::string response;
        
        if (request.method == "GET" && request.path == "/") {
            response = generate_dashboard();
        } else if (request.method == "GET" && request.path == "/api/messages") {
            response = generate_messages_api();
        } else if (request.method == "GET" && request.path == "/api/metrics") {
            response = generate_metrics_api();
        } else {
            response = generate_404_response();
        }
        
        send(client_fd, response.c_str(), response.length(), 0);
        close(client_fd);
    }
    
    HttpRequest parse_http_request(int client_fd, const std::string& raw_request) {
        HttpRequest request;
        request.client_fd = client_fd;
        request.timestamp = std::chrono::high_resolution_clock::now();
        
        std::istringstream stream(raw_request);
        std::string line;
        
        // Parse request line
        if (std::getline(stream, line)) {
            std::istringstream line_stream(line);
            line_stream >> request.method >> request.path;
        }
        
        // Parse headers
        while (std::getline(stream, line) && line != "\r") {
            size_t colon_pos = line.find(':');
            if (colon_pos != std::string::npos) {
                std::string key = line.substr(0, colon_pos);
                std::string value = line.substr(colon_pos + 2);
                request.headers[key] = value;
            }
        }
        
        return request;
    }
    
    std::string generate_dashboard() {
        std::ostringstream html;
        html << "HTTP/1.1 200 OK\r\n";
        html << "Content-Type: text/html\r\n";
        html << "Connection: close\r\n\r\n";
        html << "<!DOCTYPE html><html><head><title>Chat Server Dashboard</title>";
        html << "<style>body{font-family:Arial,sans-serif;margin:20px;background:#f4f4f4;}";
        html << ".container{background:white;padding:20px;border-radius:8px;box-shadow:0 2px 4px rgba(0,0,0,0.1);}";
        html << ".metric{display:inline-block;margin:10px;padding:15px;background:#007bff;color:white;border-radius:4px;}";
        html << "</style></head><body>";
        html << "<div class='container'>";
        html << "<h1>Multi-threaded Chat Server Dashboard</h1>";
        html << "<div class='metric'>Active Connections: " << metrics.active_connections.load() << "</div>";
        html << "<div class='metric'>Total Connections: " << metrics.total_connections.load() << "</div>";
        html << "<div class='metric'>Messages Sent: " << metrics.messages_sent.load() << "</div>";
        html << "<div class='metric'>HTTP Requests: " << metrics.http_requests.load() << "</div>";
        html << "<div class='metric'>Avg Latency: " << std::fixed << std::setprecision(2) << metrics.get_avg_latency_ms() << "ms</div>";
        html << "<h2>API Endpoints</h2>";
        html << "<ul><li><a href='/api/messages'>/api/messages</a> - Recent chat messages</li>";
        html << "<li><a href='/api/metrics'>/api/metrics</a> - Performance metrics</li></ul>";
        html << "</div></body></html>";
        return html.str();
    }
    
    std::string generate_messages_api() {
        auto messages = message_store->get_recent_messages(20);
        
        std::ostringstream json;
        json << "HTTP/1.1 200 OK\r\n";
        json << "Content-Type: application/json\r\n";
        json << "Connection: close\r\n\r\n";
        json << "{\"messages\":[";
        
        for (size_t i = 0; i < messages.size(); ++i) {
            if (i > 0) json << ",";
            json << "{\"username\":\"" << messages[i].username << "\",";
            json << "\"content\":\"" << messages[i].content << "\",";
            json << "\"timestamp\":" << std::chrono::duration_cast<std::chrono::seconds>(
                messages[i].timestamp.time_since_epoch()).count() << "}";
        }
        
        json << "]}";
        return json.str();
    }
    
    std::string generate_metrics_api() {
        std::ostringstream json;
        json << "HTTP/1.1 200 OK\r\n";
        json << "Content-Type: application/json\r\n";
        json << "Connection: close\r\n\r\n";
        json << "{";
        json << "\"active_connections\":" << metrics.active_connections.load() << ",";
        json << "\"total_connections\":" << metrics.total_connections.load() << ",";
        json << "\"messages_sent\":" << metrics.messages_sent.load() << ",";
        json << "\"http_requests\":" << metrics.http_requests.load() << ",";
        json << "\"avg_latency_ms\":" << std::fixed << std::setprecision(2) << metrics.get_avg_latency_ms();
        json << "}";
        return json.str();
    }
    
    std::string generate_404_response() {
        return "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n404 Not Found";
    }
    
    void message_broadcaster() {
        while (running.load()) {
            ChatMessage msg;
            if (message_queue.dequeue(msg)) {
                broadcast_message(msg);
                metrics.messages_sent++;
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    }
    
    void broadcast_message(const ChatMessage& msg) {
        std::string formatted_msg = "[" + msg.username + "] " + msg.content + "\n";
        
        std::lock_guard<std::mutex> lock(clients_mutex);
        auto it = clients.begin();
        while (it != clients.end()) {
            if (it->second->fd != msg.client_fd && it->second->is_active.load()) {
                ssize_t sent = send(it->second->fd, formatted_msg.c_str(), formatted_msg.length(), MSG_NOSIGNAL);
                if (sent < 0) {
                    it->second->is_active = false;
                    close(it->second->fd);
                    metrics.active_connections--;
                    it = clients.erase(it);
                    continue;
                }
            }
            ++it;
        }
    }
    
    void cleanup_client(int client_fd) {
        std::lock_guard<std::mutex> lock(clients_mutex);
        auto it = clients.find(client_fd);
        if (it != clients.end()) {
            close(client_fd);
            clients.erase(it);
            metrics.active_connections--;
        }
    }
    
    void report_metrics() {
        while (running.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(10));
            
            std::cout << "\n=== Performance Metrics ===" << std::endl;
            std::cout << "Active Connections: " << metrics.active_connections.load() << std::endl;
            std::cout << "Total Connections: " << metrics.total_connections.load() << std::endl;
            std::cout << "Messages Sent: " << metrics.messages_sent.load() << std::endl;
            std::cout << "HTTP Requests: " << metrics.http_requests.load() << std::endl;
            std::cout << "Average Latency: " << std::fixed << std::setprecision(2) 
                     << metrics.get_avg_latency_ms() << "ms" << std::endl;
            std::cout << "=========================" << std::endl;
        }
    }
    
    void shutdown() {
        running = false;
        
        if (chat_socket_fd >= 0) {
            close(chat_socket_fd);
        }
        if (http_socket_fd >= 0) {
            close(http_socket_fd);
        }
        
        // Close all client connections
        std::lock_guard<std::mutex> lock(clients_mutex);
        for (auto& client_pair : clients) {
            close(client_pair.second->fd);
        }
        clients.clear();
    }
};

// Usage example and testing
int main() {
    try {
        std::cout << "Starting High-Performance Multi-threaded Chat and Web Server" << std::endl;
        std::cout << "Optimized for multi-core systems with lock-free queues" << std::endl;
        std::cout << "Features: Thread pooling, connection multiplexing, performance monitoring" << std::endl;
        
        ChatWebServer server;
        server.run();
        
    } catch (const std::exception& e) {
        std::cerr << "Server error: " << e.what() << std::endl;
        return 1;
    }
    
    return 0;
}
