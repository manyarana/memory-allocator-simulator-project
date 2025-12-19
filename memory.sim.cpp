// MemorySim.cpp
// Compile: g++ -std=c++17 -pthread MemorySim.cpp -o MemorySim
// Example run: ./MemorySim 65536 6 20

#include <unistd.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <mutex>
#include <thread>
#include <atomic>
#include <condition_variable>
#include <iostream>
#include <vector>
#include <semaphore.h>
#include <csignal>
#include <chrono>
#include <fstream>
#include <random>
#include <cstring>
#include <iomanip>

using namespace std;

enum Strategy { FIRST_FIT, BEST_FIT, WORST_FIT };

struct Block {
    size_t start, size;
    bool free;
    int owner;
    Block* next;
    Block(size_t s, size_t sz, bool f = true, int o = 0)
        : start(s), size(sz), free(f), owner(o), next(nullptr) {}
};

mutex alloc_mutex;
atomic<bool> running(true);
vector<thread> workers;
int unbuf_fd = -1;
ofstream logbuf;
Block* head = nullptr;
size_t TOTAL_MEM = 0;
int nextAllocId = 1;
int pipefd[2];

static string timestamp() {
    timeval tv;
    gettimeofday(&tv, nullptr);
    tm* tm_info = localtime(&tv.tv_sec);
    char buf[64];
    strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", tm_info);
    char out[80];
    snprintf(out, sizeof(out), "%s.%03ld", buf, tv.tv_usec / 1000);
    return out;
}

void logEvent(const string& msg) {
    string line = "[" + timestamp() + "] " + msg + "\n";
    logbuf << line;
    logbuf.flush();
    write(unbuf_fd, line.c_str(), line.size());
}

void mergeFree() {
    Block* b = head;
    while (b && b->next) {
        if (b->free && b->next->free) {
            Block* n = b->next;
            b->size += n->size;
            b->next = n->next;
            delete n;
        } else b = b->next;
    }
}

void logMemoryMap() {
    Block* b = head;
    size_t freeTotal = 0;
    int idx = 0;
    while (b) {
        stringstream ss;
        ss << "BLK[" << idx++ << "] start=" << b->start
           << " size=" << b->size << " free=" << b->free
           << " owner=" << b->owner;
        logEvent(ss.str());
        if (b->free) freeTotal += b->size;
        b = b->next;
    }
    logEvent("Summary: total=" + to_string(TOTAL_MEM) +
             " free_total=" + to_string(freeTotal));
}

int allocateBlock(size_t req, Strategy strat, int owner) {
    lock_guard<mutex> lock(alloc_mutex);
    Block *chosen = nullptr, *cur = head, *curPrev = nullptr;

    if (strat == FIRST_FIT) {
        while (cur) {
            if (cur->free && cur->size >= req) { chosen = cur; break; }
            curPrev = cur; cur = cur->next;
        }
    } else if (strat == BEST_FIT) {
        size_t bestSize = SIZE_MAX;
        while (cur) {
            if (cur->free && cur->size >= req && cur->size < bestSize) {
                chosen = cur; bestSize = cur->size;
            }
            cur = cur->next;
        }
    } else {
        size_t worst = 0;
        while (cur) {
            if (cur->free && cur->size >= req && cur->size > worst) {
                chosen = cur; worst = cur->size;
            }
            cur = cur->next;
        }
    }

    if (!chosen) return 0;
    if (chosen->size > req) {
        Block* n = new Block(chosen->start + req, chosen->size - req);
        n->next = chosen->next;
        chosen->size = req;
        chosen->free = false;
        chosen->owner = owner;
        chosen->next = n;
    } else {
        chosen->free = false;
        chosen->owner = owner;
    }

    int allocId = nextAllocId++;
    logEvent("ALLOC id=" + to_string(allocId) +
             " owner=" + to_string(owner) +
             " start=" + to_string(chosen->start) +
             " size=" + to_string(chosen->size));
    return allocId;
}

void freeByOwner(int owner) {
    lock_guard<mutex> lock(alloc_mutex);
    Block* b = head;
    int freed = 0;
    while (b) {
        if (!b->free && b->owner == owner) {
            b->free = true;
            b->owner = 0;
            freed++;
        }
        b = b->next;
    }
    if (freed) {
        logEvent("FREE owner=" + to_string(owner) + " blocks=" + to_string(freed));
        mergeFree();
    }
}

void performCompaction() {
    lock_guard<mutex> lock(alloc_mutex);
    Block* newHead = nullptr;
    Block* last = nullptr;
    Block* cur = head;
    size_t pos = 0;

    while (cur) {
        if (!cur->free) {
            Block* nb = new Block(pos, cur->size, false, cur->owner);
            pos += cur->size;
            if (!newHead) newHead = nb;
            else last->next = nb;
            last = nb;
        }
        cur = cur->next;
    }
    if (pos < TOTAL_MEM) {
        Block* fb = new Block(pos, TOTAL_MEM - pos, true, 0);
        if (!newHead) newHead = fb;
        else last->next = fb;
    }
    cur = head;
    while (cur) { Block* n = cur->next; delete cur; cur = n; }
    head = newHead;
    logEvent("COMPACTION done. Free_start=" + to_string(pos));
}

void sigHandler(int) {
    char c = 'C';
    write(pipefd[1], &c, 1);
}

void compactorThread() {
    char buf[8];
    while (running) {
        ssize_t r = read(pipefd[0], buf, sizeof(buf));
        if (r > 0) {
            logEvent("Signal-triggered compaction");
            performCompaction();
        }
    }
}

void processThread(int id, Strategy strat) {
    srand(time(nullptr) ^ id);
    while (running) {
        size_t req = (rand() % (TOTAL_MEM / 8)) + 1;
        int alloc = allocateBlock(req, strat, id);
        if (alloc) {
            this_thread::sleep_for(chrono::milliseconds(100 + rand() % 400));
            freeByOwner(id);
        } else {
            this_thread::sleep_for(chrono::milliseconds(100));
        }
        this_thread::sleep_for(chrono::milliseconds(100 + rand() % 300));
    }
}

void stopHandler(int) {
    running = false;
    char x = 'X';
    write(pipefd[1], &x, 1);
}

void printProgressBar(int elapsed, int total) {
    const int width = 40;
    float progress = (float)elapsed / total;
    int pos = progress * width;
    cout << "\r⏳ Running simulation: [";
    for (int i = 0; i < width; ++i) {
        if (i < pos) cout << "=";
        else if (i == pos) cout << ">";
        else cout << " ";
    }
    cout << "] " << setw(3) << int(progress * 100) << "% (" << elapsed << "s/" << total << "s)" << flush;
}

int main(int argc, char** argv) {
    if (argc < 4) {
        cerr << "Usage: " << argv[0] << " <total_mem> <threads> <seconds>\n";
        return 1;
    }

    TOTAL_MEM = stoull(argv[1]);
    int nThreads = stoi(argv[2]);
    int runSecs = stoi(argv[3]);

    cout << "\n===========================================\n";
    cout << "🧠  MEMORY MANAGEMENT SIMULATOR\n";
    cout << "===========================================\n";
    cout << "Total Memory: " << TOTAL_MEM << " bytes\n";
    cout << "Threads:      " << nThreads << "\n";
    cout << "Run Time:     " << runSecs << " seconds\n";
    cout << "===========================================\n\n";

    head = new Block(0, TOTAL_MEM, true, 0);
    logbuf.open("memsim_buf.log");
    unbuf_fd = open("memsim_unbuf.log", O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (unbuf_fd == -1) { perror("open"); return 1; }

    logEvent("Simulator start total=" + to_string(TOTAL_MEM) +
             " threads=" + to_string(nThreads) +
             " run=" + to_string(runSecs) + "s");
    logMemoryMap();

    pipe(pipefd);
    fcntl(pipefd[1], F_SETFL, O_NONBLOCK);

    struct sigaction sa{};
    sa.sa_handler = sigHandler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGALRM, &sa, nullptr);

    struct sigaction sa2{};
    sa2.sa_handler = stopHandler;
    sigemptyset(&sa2.sa_mask);
    sigaction(SIGINT, &sa2, nullptr);

    itimerval itv{};
    itv.it_interval.tv_sec = 3;
    itv.it_value.tv_sec = 3;
    setitimer(ITIMER_REAL, &itv, nullptr);

    thread compactor(compactorThread);

    for (int i = 0; i < nThreads; ++i)
        workers.emplace_back(processThread, i + 1, static_cast<Strategy>(i % 3));

    for (int i = 0; i <= runSecs && running; ++i) {
        printProgressBar(i, runSecs);
        this_thread::sleep_for(chrono::seconds(1));
    }
    cout << "\n✅ Simulation complete!\n";

    running = false;
    char x = 'X'; write(pipefd[1], &x, 1);

    for (auto& t : workers) t.join();
    compactor.join();

    logEvent("Final memory map:");
    logMemoryMap();

    cout << "\n==================== FINAL SUMMARY ====================\n";
    cout << left << setw(25) << "Total Memory:" << TOTAL_MEM << " bytes\n";
    cout << left << setw(25) << "Threads Simulated:" << nThreads << "\n";
    cout << left << setw(25) << "Run Duration:" << runSecs << " seconds\n";
    cout << left << setw(25) << "Total Allocations:" << nextAllocId - 1 << "\n";
    cout << "=======================================================\n";

    close(unbuf_fd);
    close(pipefd[0]);
    close(pipefd[1]);
    logbuf.close();
    while (head) { Block* n = head->next; delete head; head = n; }

    cout << "Logs written to memsim_buf.log and memsim_unbuf.log\n";
    return 0;
}
