#include <iostream>
#include <vector>
#include <thread>
#include <chrono>
#include <numeric>
#include <algorithm>
#include <atomic>
#include <mutex>

using namespace std;

// Global lock-free counters for throughput and correctness
atomic<uint64_t> total_requests{0};
atomic<uint64_t> successful_requests{0};
atomic<uint64_t> failed_requests{0};

vector<double> global_latencies;
mutex aggregation_mutex;

enum class OrderType : uint8_t{
    LIMIT = 0,
    MARKET = 1
};
enum class OrderSide : uint8_t{
    SELL = 0,
    BUY = 1
};

struct Order{
    uint64_t id;
    uint32_t quantity;
    uint32_t price;
    OrderSide side;  // Buy or Sell
    OrderType type;  // Market or Limit
};

// Simulates sending an order to the contestant's platform
bool send_mock_network_request() {
    // In production, drop in Boost.Asio or uWebSockets here.
    this_thread::sleep_for(chrono::microseconds(rand() % 1000 + 500));
    return true; // Simulate a successful HTTP 200 / WebSocket ACK
}

void bot_worker(int bot_id, int requests_per_bot) {
    // THREAD-LOCAL STORAGE: Pre-allocate memory to avoid O(N) allocation overhead
    // during the hot loop. This ensures recording latency is an O(1) operation.
    vector<double> local_latencies;
    local_latencies.reserve(requests_per_bot);

    for (int i = 0; i < requests_per_bot; ++i) {
        auto start_time = chrono::steady_clock::now();

        // Execute the network request
        bool success = send_mock_network_request();

        auto end_time = chrono::steady_clock::now();
        double latency_us = chrono::duration_cast<chrono::microseconds>(end_time - start_time).count();

        local_latencies.push_back(latency_us);
        total_requests.fetch_add(1, memory_order_relaxed);

        if (success) {
            successful_requests.fetch_add(1, memory_order_relaxed);
        } else {
            failed_requests.fetch_add(1, memory_order_relaxed);
        }
    }

    // Aggregate local metrics into the global pool ONLY when the bot finishes
    lock_guard<mutex> lock(aggregation_mutex);
    global_latencies.insert(global_latencies.end(), local_latencies.begin(), local_latencies.end());
}

void calc_and_print_metrics(vector<double>& latencies, double total_time_sec) {
    if (latencies.empty()) return;

    // Sort latencies to calculate percentiles
    sort(latencies.begin(), latencies.end());

    size_t n = latencies.size();
    double p50 = latencies[n * 0.50];
    double p90 = latencies[n * 0.90];
    double p99 = latencies[n * 0.99];
    double max_lat = latencies.back();

    double tps = total_requests.load() / total_time_sec;

    cout << "\n--- Load Test Results ---\n";
    cout << "Total Requests : " << total_requests.load() << "\n";
    cout << "Successful     : " << successful_requests.load() << "\n";
    cout << "Failed         : " << failed_requests.load() << "\n";
    cout << "Throughput     : " << tps << " TPS\n\n";
    
    cout << "--- Latency Metrics (Microseconds) ---\n";
    cout << "p50 (Median)   : " << p50 << " us\n";
    cout << "p90 Latency    : " << p90 << " us\n";
    cout << "p99 Latency    : " << p99 << " us\n";
    cout << "Max Latency    : " << max_lat << " us\n";
}

int main() {
    const int NUM_BOTS = 1000;
    const int REQUESTS_PER_BOT = 100;

    cout << "Spawning " << NUM_BOTS << " concurrent bots...\n";

    auto test_start = chrono::steady_clock::now();

    // Spawn threads
    vector<thread> bots;
    for (int i = 0; i < NUM_BOTS; ++i) {
        bots.emplace_back(bot_worker, i, REQUESTS_PER_BOT);
    }

    // Join threads
    for (auto& bot : bots) {
        bot.join();
    }

    auto test_end = chrono::steady_clock::now();
    double total_time_sec = chrono::duration_cast<chrono::milliseconds>(test_end - test_start).count() / 1000.0;

    calc_and_print_metrics(global_latencies, total_time_sec);

    return 0;
}