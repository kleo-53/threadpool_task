#include <iostream>
#include <vector>
#include <queue>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <utility>
#include <chrono>
#include <future>
#include <memory>
#include <stdexcept>
#include <cstdlib>

using namespace std;

class ThreadPool {
private:
    vector<thread> threads;
    mutex mu;
    condition_variable cv;
    queue<function<void()>> tasks;
    bool stop = false;
    size_t active_tasks = 0;
    condition_variable cv_done;
    mutex err_mu;
public:
    ThreadPool(int t_count) {
        for (size_t i = 0; i < t_count; ++i) {
            threads.emplace_back(&ThreadPool::worker, this);
        }
    }
    size_t getThreadCount() {
        return threads.size();
    }
    ~ThreadPool() {
        shutdown();
    }
    ThreadPool(const ThreadPool&) = delete;

    void worker() {
        while (true) {
            function<void()> task;
            {
                unique_lock<mutex> lock(mu);
                cv.wait(lock, [this] { return stop || !tasks.empty(); });
                if (stop && tasks.empty()) return;
                task = move(tasks.front());
                tasks.pop();
                ++active_tasks;
            }
            try {
                task();
            }
            catch (const exception& e) {
                lock_guard<mutex> lock(err_mu);
                cerr << "task exception: " << e.what() << "\n";
            }
            catch (...) {
                lock_guard<mutex> lock(err_mu);
                cerr << "task exception: unknown\n";
            }

            {
                lock_guard<mutex> lock(mu);
                --active_tasks;
                if (tasks.empty() && active_tasks == 0) {
                    cv_done.notify_all();
                }
            }
        }
    }

    template <typename F>
    auto enqueue(F&& f) -> future<decltype(f())> {
        using R = decltype(f());
        auto task_ptr = make_shared<packaged_task<R()>>(std::forward<F>(f));
        auto res = task_ptr->get_future();
        {
            lock_guard<mutex> lock(mu);
            if (stop) throw runtime_error("enqueue after shutdown");
            tasks.emplace([task_ptr] { (*task_ptr)(); });
        }
        cv.notify_one();
        return res;
    }

    void shutdown() {
        {
            lock_guard<mutex> lock(mu);
            if (stop) return;
            stop = true;
        }
        cv.notify_all();
        for (auto& t : threads) {
            if (t.joinable()) t.join();
        }
    }

    void wait_all() {
        unique_lock<mutex> lock(mu);
        cv_done.wait(lock, [this] {
            return tasks.empty() && active_tasks == 0;
        });
    }
};

int main()
{
    ThreadPool pool(4);

    for (int i = 0; i < 8; ++i) {
        pool.enqueue([i] {
            ostringstream oss;
            this_thread::sleep_for(chrono::milliseconds(1 + rand() % 100));
            oss << "task " << i << " in thread " << this_thread::get_id() << "\n";
            cout << oss.str();
        });
    }

    auto f1 = pool.enqueue([] {
        this_thread::sleep_for(chrono::milliseconds(1 + rand() % 100));
        return "test_pool"; }
    );
    auto f2 = pool.enqueue([] { return 3.14; });
    std::cout << f1.get() << "\n";
    std::cout << f2.get() << "\n";
    std::cout << "main done\n";

    pool.wait_all();
    cout << "all done\n";

    auto bad = pool.enqueue([]() -> int { throw runtime_error("boom"); });
    try { bad.get(); }
    catch (const exception& e) { cout << "caught: " << e.what() << "\n"; }

    pool.shutdown();
    cout << "shutdown called\n";

    pool.wait_all();
    cout << "wait_all after shutdown\n";

    try {
        pool.enqueue([] {});
        cout << "ERROR: should have thrown\n";
    }
    catch (const exception& e) {
        cout << "enqueue after shutdown: " << e.what() << "\n";
    }

    return 0;
}
