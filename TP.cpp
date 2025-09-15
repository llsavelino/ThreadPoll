#include <iostream>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <future>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <utility>
#include <tuple>
#include <vector>
#include <queue>

class ThreadPool {
    private: std::vector<std::thread> workers;
    private: std::queue<std::function<void()>> tasks;

    private: std::mutex queue_mutex;
    private: std::condition_variable condition;
    private: std::atomic<bool> stop;
    
    public:
    
    ThreadPool(size_t threads) : stop(false) {
        for (size_t i = 0; i < threads; ++i) {
            workers.emplace_back([this] {
                while (true) {
                    std::function<void()> task;
                    {
                        std::unique_lock<std::mutex> lock(this->queue_mutex);
                        this->condition.wait(lock, [this] {
                            return this->stop || !this->tasks.empty();
                        });

                        if (this->stop && this->tasks.empty()) return;

                        task = std::move(this->tasks.front());
                        this->tasks.pop();
                    }
                    task();
                }
            });
        }
    }
    
    template<class F, class... Args> auto enqueue(F&& f, Args&&... args)
        -> std::future<typename std::result_of<F(Args...)>::type>
    {
        using return_type = typename std::result_of<F(Args...)>::type;

        auto task = std::make_shared<std::packaged_task<return_type()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...)
        );

        std::future<return_type> res = task->get_future();
        {
            std::unique_lock<std::mutex> lock(queue_mutex);

            if (stop) throw std::runtime_error("enqueue em pool parado");

            tasks.emplace([task]() { (*task)(); });
        }
        condition.notify_one();
        return res;
    }

    ~ThreadPool() {
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            stop = true;
        }
        condition.notify_all();
        for (std::thread &worker : workers) if (worker.joinable()) worker.join();
    }
};

int main() {
    ThreadPool pool(4);

    auto f1 = pool.enqueue([] {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        return 60 + 10;
    });

    auto f2 = pool.enqueue([](int a, int b) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        return a + b;
    }, 10, 20);

    int resultado1 = f1.get();
    int resultado2 = f2.get();

    std::cout << "Resultado soma: " << resultado2 - resultado1 << "\n";

    return 0;
}
