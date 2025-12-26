# Pthread report 
  112062527 陳俞靜
  114065501 蔡宛秦

## Table of contents


- [Implementation](#implementation)
  - [1. TSQueue](#1-tsqueue)
  - [2. Thread Management](#2-thread-management)
	- [WRITER](#writer)
	- [PRODUCER](#producer)
	- [CONSUMER](#consumer)
  - [3. Main Control and Coordination](#3-main-control-and-coordination)
- [Experiment](#Experiment)
	- [1. `CONSUMER_CONTROLLER_CHECK_PERIOD`](#1-different-values-of-consumer_controller_check_period)
	- [2. `THRESHOLD_PERCENTAGE`](#2-different-values-of-consumer_controller_low_threshold_percentage-and-consumer_controller_high_threshold_percentage)
	- [3. `WORKER_QUEUE_SIZE`](#3-different-values-of-worker_queue_size)
	- [4. `WRITER_QUEUE_SIZE`](#4-what-happens-if-writer_queue_size-is-very-small)
	- [5. `READER_QUEUE_SIZE`](#5-what-happens-if-reader_queue_size-is-very-small)
- [Test report](#test-report)
- [Difficulties](#Difficulties)
- [Contributions](#contributions)

＊註：可點擊藍色文字前往查看詳細資訊


## Implementation
### 1. TSQueue
- `ts_queue.hpp`

	TSQueue (Thread Safe Queue) 是 Producer–Consumer 系統的核心。所有 Reader、Producer、Consumer、Writer 都會透過此 Thread-Safe Queue 交換資料，因此 TSQueue 必須滿足：多執行緒安全（thread-safe）、避免 busy waiting、保障 enqueue / dequeue 的正確性

	> `#include <pthread.h>` : 引入 POSIX threads（pthread）函式庫，裡面定義了 pthread_t、pthread_mutex_t、pthread_cond_t 等操作函示

	> `#ifndef TS_QUEUE_HPP`, `#define TS_QUEUE_HPP`: 是include guard，避免同一個 header 被重複 include 多次導致重複定義：  若尚未定義 TS_QUEUE_HPP，則定義它並展開下面的內容。若已定義，後續內容會被略過 (ifndef = if not defined)


	```c
	#include <pthread.h>

	#ifndef TS_QUEUE_HPP 
	#define TS_QUEUE_HPP

	#define DEFAULT_BUFFER_SIZE 200

	template <class T>
	class TSQueue {
	public:
		TSQueue(); // constructor
		explicit TSQueue(int max_buffer_size);
		~TSQueue(); // destructor
		void enqueue(T item);
		T dequeue();
		int get_size();
	private:
		int buffer_size; // the maximum buffer size
		T* buffer; // the buffer containing values of the queue
		int size; // the current size of the buffer
		int head; // the index of first item in the queue
		int tail; // the index of last item in the queue
		pthread_mutex_t mutex; // pthread mutex lock
		pthread_cond_t cond_enqueue, cond_dequeue; // pthread conditional variable
	};

	// Implementation start
	template <class T>
	TSQueue<T>::TSQueue() : TSQueue(DEFAULT_BUFFER_SIZE) {
	}

	template <class T>
	TSQueue<T>::TSQueue(int buffer_size) : buffer_size(buffer_size) {
		// TODO: implements TSQueue constructor // ADD
		this->size = 0; 
		this->head = 0;
		this->tail = 0;
		this->buffer = new T[buffer_size]; // 動態配置陣列空間

		// 初始化 Mutex 和 Condition Variables
		pthread_mutex_init(&mutex, nullptr);
		pthread_cond_init(&cond_enqueue, nullptr); 
		pthread_cond_init(&cond_dequeue, nullptr); 
	}

	template <class T>
	TSQueue<T>::~TSQueue() {
		// TODO: implenents TSQueue destructor  // ADD
		delete[] buffer; // 釋放記憶體與銷毀鎖
		pthread_mutex_destroy(&mutex); // 銷毀 mutex / condition 變數
		pthread_cond_destroy(&cond_enqueue);
		pthread_cond_destroy(&cond_dequeue);
	}

	template <class T>
	void TSQueue<T>::enqueue(T item) { // 尾端加入元素
		// TODO: enqueues an element to the end of the queue // ADD
		pthread_mutex_lock(&mutex); // Lock 保護共享資源 buffer, head, tail, size

		// 如果 Queue 滿了，必須等待 cond_enqueue (代表有人執行了dequeue釋出空間)
		while (size == buffer_size) {
			pthread_cond_wait(&cond_enqueue, &mutex);
		}

		buffer[tail] = item; // 放入資料
		tail = (tail + 1) % buffer_size; // 移動尾端索引
		size++;
		pthread_cond_signal(&cond_dequeue); // 通知正在等 dequeue 的人可以拿了
		pthread_mutex_unlock(&mutex);
	}

	template <class T>
	T TSQueue<T>::dequeue() { // 取出第一個元素
		// TODO: dequeues the first element of the queue // ADD
		pthread_mutex_lock(&mutex);

		while (size == 0) { // 如果 Queue 空了
			pthread_cond_wait(&cond_dequeue, &mutex); // 用cond_dequeue等待下一次變成非空的事件
		}

		T item = buffer[head]; // 取得資料
		head = (head + 1) % buffer_size; // 移動頭端索引
		size--;

		pthread_cond_signal(&cond_enqueue); // 通知正在等 enqueue 的人可以放了

		pthread_mutex_unlock(&mutex);
		return item;
	}

	template <class T>
	int TSQueue<T>::get_size() { // 取得 queue 長度
		// TODO: returns the size of the queue // ADD
		pthread_mutex_lock(&mutex);
		int current_size = size;
		pthread_mutex_unlock(&mutex);
		return current_size;
	}

	#endif // TS_QUEUE_HPP
	```

### 2. Thread Management

#### PRODUCER

Producer 會持續：1. 從 Input Queue 取出 Item 2. 使用 `transformer->producer_transform()` 處理 value 3. 放回 Worker Queue

- `producer.hpp`

	- `pthread_create(&t, nullptr, Producer::process, this);`
		pthread 建立一個 thread，thread 初始從 Producer::process(void *ptr) 開始執行，接著把 this 傳給它，所以 process 可以知道是哪個 Producer instance。Producer 的任務就是把 raw data（Reader 讀到的原始資料）轉換成 Worker 能直接處理的格式或數值。沒有這一步 Worker 就沒辦法做後續的運算

		| pthread_create 參數   | 含義                                    |
		| ------------------- | ------------------------------------- |
		| `&t`                | 返回 thread id                          |
		| `nullptr`           | thread 預設屬性                           |
		| `Producer::process` | **必須是 static**，給 pthread 當作 thread 入口 |
		| `this`              | 傳給 process 的參數，你想讓執行緒知道是哪個物件          |
		
		- 為什麼不能直接給一個 class 的 member function(**不是 static**)？: 非靜態成員函式的型態：`void* ClassName::MemberFunction(ClassName* this, void* arg);`，這個有參數 this，所以形狀跟 pthread 要求的 `void* (*)(void*)` 不一樣

	```c
	#include <pthread.h>
	#include "thread.hpp"
	#include "ts_queue.hpp"
	#include "item.hpp"
	#include "transformer.hpp"

	#ifndef PRODUCER_HPP
	#define PRODUCER_HPP

	class Producer : public Thread {
	public:
		Producer(TSQueue<Item*>* input_queue, TSQueue<Item*>* worker_queue, Transformer* transfomrer); // constructor
		~Producer(); // destructor
		virtual void start();
	private:
		TSQueue<Item*>* input_queue;
		TSQueue<Item*>* worker_queue;
		Transformer* transformer;
		static void* process(void* arg); // the method for pthread to create a producer thread
	};
	Producer::Producer(TSQueue<Item*>* input_queue, TSQueue<Item*>* worker_queue, Transformer* transformer)
		: input_queue(input_queue), worker_queue(worker_queue), transformer(transformer) {
	}

	Producer::~Producer() {}
	void Producer::start() {
		// TODO: starts a Producer thread // ADD
		pthread_create(&t, nullptr, Producer::process, this); // 建立一獨立的producer thread  
		// 第三個參數是 static function、第四個參數把 this 傳進去讓執行緒可以取得物件內容
	}

	void* Producer::process(void* arg) {
		// TODO: implements the Producer's work // ADD
		Producer* producer = static_cast<Producer*>(arg); // arg 轉回 Producer 物件，呼應 pthread_create 第四個 this 就是這裡的 arg
		while (true) {
			Item* item = producer->input_queue->dequeue(); // 1. 從 Input Queue 取出資料 (如果空了卡住在這等)
			item->val = producer->transformer->producer_transform(item->opcode, item->val); // 2. 進行轉換 (只轉換 value，不改 opcode 與 key) Producer 把 raw data轉換成 Worker 能直接處理的格式或數值
			producer->worker_queue->enqueue(item); // 3. 將處理好的資料放入 Worker Queue
		}
		
		return nullptr;
	}

	#endif // PRODUCER_HPP
	```

#### WRITER

- `Writer.hpp`

	Writer 負責最後：從 Output Queue 取 item、寫入 output file、刪除記憶體（因為 Item 是用 new 配置）

	- `Item* item = writer->output_queue->dequeue();` : Writer 沒有直接寫 `pthread_cond_wait()`，而是呼叫了一個會 blocking 的函式：`dequeue()`。
		- blocking dequeue：Thread 睡著等資料，不用一直重複檢查 queue。 → 不浪費 CPU
		- busy-wait：Thread 一直用 while 迴圈狂看 queue 有沒有資料

	```c
	#include <fstream>
	#include "thread.hpp"
	#include "ts_queue.hpp"
	#include "item.hpp"

	#ifndef WRITER_HPP
	#define WRITER_HPP

	class Writer : public Thread {
	public:
		Writer(int expected_lines, std::string output_file, TSQueue<Item*>* output_queue); // constructor
		~Writer(); // destructor
		virtual void start() override;
	private:
		int expected_lines; // the expected lines to write,
		std::ofstream ofs;
		TSQueue<Item*> *output_queue;
		static void* process(void* arg); // the method for pthread to create a writer thread
	};

	// Implementation start
	Writer::Writer(int expected_lines, std::string output_file, TSQueue<Item*>* output_queue)
		: expected_lines(expected_lines), output_queue(output_queue) {
		ofs = std::ofstream(output_file);
	}

	Writer::~Writer() {
		ofs.close();
	}

	void Writer::start() {
		// TODO: starts a Writer thread // ADD
		pthread_create(&t, 0, Writer::process, (void*)this); // 建立 writer thread
	}

	void* Writer::process(void* arg) {
		// TODO: implements the Writer's work // ADD
		Writer* writer = (Writer*)arg;

		for (int i = 0; i < writer->expected_lines; i++) { // Writer 需要寫入固定行數 (expected_lines)
			Item* item = writer->output_queue->dequeue(); // 1. 從 Output Queue 取出資料
			writer->ofs << item->key << " " << item->val << " " << item->opcode << "\n"; // 2. 寫入檔案 (格式: key value opcode)
			delete item; // 3. 釋放記憶體！因為 Item 是用 new 產生並傳過來的，Writer 是最後一站，要負責 delete
		}
		writer->ofs.close();
		return nullptr;
	}

	#endif // WRITER_HPP
	```
#### CONSUMER
Consumer 執行緒扮演了工作執行者的角色。從`worker_queue`取得半成品數據，執行主要的計算轉換，然後將結果放入`output_queue`，待 Writer 寫入。
- `Transformer` 實例同時被 Producer 與 ConsumerController（及其啟動的 Consumer）使用，確保資料處理邏輯一致。
- `取消機制`（Thread Cancellation）： 
	- `is_cancel` + `PTHREAD_CANCEL_DISABLE` Consumer 執行工作（取 item → 計算 → 放回 queue）時暫時禁止取消，避免中途被終止導致資料結構損壞或資源洩漏。
	- 取消型態：\
	`PTHREAD_CANCEL_DEFERRED`（延遲取消）：最常用，Thread 只會在取消點（如 pthread_cond_wait, dequeue(), read, write, sleep）才真正取消，安全性高。\
	`PTHREAD_CANCEL_ASYNCHRONOUS`（非同步取消）：危險，可能在任意指令停掉 thread，容易造成 mutex 未解鎖或資料結構損壞，不建議使用。

	<details> <summary>點擊展開：Consumer.hpp（前段初始化部分） </summary>
	
	```c
	#include <pthread.h>
	... // lib include
	#ifndef CONSUMER_HPP
	#define CONSUMER_HPP
	class Consumer : public Thread {
	public:
		Consumer(TSQueue<Item*>* worker_queue, TSQueue<Item*>* output_queue, Transformer* 	transformer);	// constructor
		~Consumer();	// destructor
		virtual void start() override;
		virtual int cancel() override;
	private:
		TSQueue<Item*>* worker_queue;
		TSQueue<Item*>* output_queue;
		Transformer* transformer;
		bool is_cancel;
		static void* process(void* arg); // Consumer thread 的入口函式
	};
	Consumer::Consumer(TSQueue<Item*>* worker_queue,
					   TSQueue<Item*>* output_queue,
					   Transformer* transformer)
		: worker_queue(worker_queue),
		  output_queue(output_queue),
		  transformer(transformer) {
			is_cancel = false;}		// Consumer() 建構子本體
	Consumer::~Consumer() {}
	```
	</details>
	...續 函式部分

	```c
	void Consumer::start() {
		// TODO: starts a Consumer thread
		// 建立 Consumer thread
		// &t: 儲存 thread ID
		// nullptr: 預設屬性
		// Consumer::process: 執行入口
		// this: 傳入當前 Consumer 物件
		pthread_create(&t, nullptr, Consumer::process, this);
	}
	int Consumer::cancel() {
		// TODO
		this->is_cancel = true;	// 標記取消，並嘗試終止 thread
	    int result = pthread_cancel(this->t); 
	    return result;
	}
	void* Consumer::process(void* arg) {
		Consumer* consumer = (Consumer*)arg; // 轉回Consumer標
		pthread_setcanceltype(PTHREAD_CANCEL_DEFERRED, 	nullptr); // 設定取消型態為延遲取消	（Deferred）
		while (!consumer->is_cancel) {
			// 暫時禁止取消，保護以下關鍵區段
			pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, 	nullptr);

			// TODO: implements the Consumer's work
			Item* item = consumer->worker_queue->dequeue(); // 從 Worker Queue 取資料，空時會自	動 wait
			item->val = consumer->transformer->consumer_transform(item->opcode, 	item->val); // 執行轉換
			consumer->output_queue->enqueue(item); // 將結果放入 Output Queue

			pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, nullptr);// 允許取消
		}
		delete consumer;	// thread 自己回收自己
		return nullptr;
	}
	```



### 3. Main Control and Coordination

`ConsumerController`
- consumercontroller
	- 根據 Worker Queue 的即時負載，動態調整 Consumer 執行緒數量，達到系統效能與資源使用的最佳化。
	- 影響對象：Consumer 執行緒（決定啟動或停止多少個 thread）。
	- 工作方式：\
		啟動與初始化 (`start()`)：建立 Controller 執行緒。\
		自動伸縮邏輯：定期檢查 Worker Queue 長度，依門檻動態增減 Consumer 執行緒。


	<details> <summary>點擊展開：consumercontroller.hpp（前段初始化部分） </summary>

	```c
	#include <pthread.h>
	#include <unistd.h>
	#include <vector>
	#include <iostream>
	#include "consumer.hpp"
	#include "ts_queue.hpp"
	#include "item.hpp"
	#include "transformer.hpp"

	#ifndef CONSUMER_CONTROLLER
	#define CONSUMER_CONTROLLER

	class ConsumerController : public Thread {
	public:
		ConsumerController(		// constructor
			TSQueue<Item*>* worker_queue,
			TSQueue<Item*>* writer_queue,
			Transformer* transformer,
			int check_period,
			int low_threshold,
			int high_threshold
		);
		~ConsumerController();	// destructor

		virtual void start();	// 啟動並管理 Consumer thread

	private:
		std::vector<Consumer*> consumers;

		TSQueue<Item*>* worker_queue;
		TSQueue<Item*>* writer_queue;

		Transformer* transformer;

		pthread_mutex_t mutex;	//// ADD

		int check_period;	// 負載檢查週期 (microsec)。
		int low_threshold;	// 工作佇列低於此值時，縮減 Consumer 數	量。
		int high_threshold;	// 高於此值時，增加 Consumer 數量。

		static void* process(void* arg);
	};

	ConsumerController::ConsumerController(	// Implementation 	start
		TSQueue<Item*>* worker_queue,
		TSQueue<Item*>* writer_queue,
		Transformer* transformer,
		int check_period,
		int low_threshold,
		int high_threshold
	) : worker_queue(worker_queue),
		writer_queue(writer_queue),
		transformer(transformer),
		check_period(check_period),
		low_threshold(low_threshold),
		high_threshold(high_threshold) {
		pthread_mutex_init(&mutex, nullptr);	//// ADD
	}
	```
	</details>
	...續 函式部分

	```c
	ConsumerController::~ConsumerController() {
		pthread_mutex_destroy(&mutex);} // 銷毀 mutex

	void ConsumerController::start() {
		// TODO: starts a ConsumerController thread
		pthread_create(&t, nullptr, ConsumerController::process, this);	
		// 將 ConsumerController::process 函式設定為新執行緒的入口。

	}

	void* ConsumerController::process(void* arg) {
		// TODO: implements the ConsumerController's work
		// ========= ConsumerController 實作 =========
		ConsumerController* controller = static_cast<ConsumerController*>(arg);

		while(true){
			int current_size = 	controller->worker_queue->get_size(); // 取得目前 Worker Queue 大小

			// --- 動態調整 Consumer 執行緒數量 ---
			if (current_size > controller->high_threshold) {
				// Queue 過長 → 新增 Consumer
				Consumer* new_consumer = new Consumer(
					controller->worker_queue,
					controller->writer_queue,
					controller->transformer
				);
				new_consumer->start(); // 啟動新 Consumer

				pthread_mutex_lock(&controller->mutex); // 鎖住 mutex，保護共享容器 consumers
				controller->consumers.push_back(new_consumer); // 安全地新增 Consumer
				pthread_mutex_unlock(&controller->mutex); // 解鎖mutex，允許其他 thread 操作
			}
			else if (current_size < controller->low_threshold && controller->consumers.	size() > 1) {
				// Queue 過短且有多個 Consumer → 移除一個
				pthread_mutex_lock(&controller->mutex); // 鎖 mutex
				Consumer* consumer_to_remove = 	controller->consumers.back(); // 安全讀取最後一個 Consumer
				controller->consumers.pop_back(); // 安全移除
				pthread_mutex_unlock(&controller->mutex); // 解鎖 mutex

				consumer_to_remove->cancel(); // 取消該Consumer
				consumer_to_remove->join();   // 等待其結束
			}
			usleep(controller->check_period); // 等待下一次檢查週期
		}

	return nullptr;
	}
	// ========= 實作結束 =========
	```


- `main.cpp`

	```c
	#include <assert.h>
	... 略
	#include "producer.hpp"
	#include "consumer_controller.hpp"
	#define READER_QUEUE_SIZE 200
	#define WORKER_QUEUE_SIZE 200
	#define WRITER_QUEUE_SIZE 4000
	#define CONSUMER_CONTROLLER_LOW_THRESHOLD_PERCENTAGE 20
	#define CONSUMER_CONTROLLER_HIGH_THRESHOLD_PERCENTAGE 80
	#define CONSUMER_CONTROLLER_CHECK_PERIOD 1000000
	int main(int argc, char** argv) {
		assert(argc == 4); 		// 確保命令列參數正確
		int n = atoi(argv[1]);	// 處理的 Item 數量
		std::string input_file_name(argv[2]); // 輸入檔案名稱
		std::string output_file_name(argv[3]); // 輸出檔案名稱

		// TODO: implements main function
		// ========= main實作 =========
		// 系統初始化
		TSQueue<Item*>* input_queue = new TSQueue<Item*>	(READER_QUEUE_SIZE);
		TSQueue<Item*>* worker_queue = new TSQueue<Item*>	(WORKER_QUEUE_SIZE);
		TSQueue<Item*>* output_queue = new TSQueue<Item*>	(WRITER_QUEUE_SIZE);
		Transformer* transformer = new Transformer();
		// 創建與啟動執行緒
		Reader* reader = new Reader(n, input_file_name, 	input_queue);
	    reader->start();
		Producer* producer = new Producer(input_queue, 	worker_queue, transformer);
	    producer->start();
		ConsumerController* controller = new ConsumerControlle(
	        worker_queue,
	        output_queue,
	        transformer,
	        CONSUMER_CONTROLLER_CHECK_PERIOD,
	        CONSUMER_CONTROLLER_LOW_THRESHOLD_PERCENTAGE,
	        CONSUMER_CONTROLLER_HIGH_THRESHOLD_PERCENTAGE
	    );
	    controller->start(); // 啟動 ConsumerController thread，動態管理 Consumer 執行緒
		Writer* writer = new Writer(n, output_file_name, 	output_queue);
	    writer->start(); // 啟動 Writer 執行緒，將 output_queue 資料寫入檔案
		
		// Main Loop： join 讓 main thread 等待特定執行緒完成，確保資料完整性
		reader->join(); // 等到 Reader 完成任務-> 所有輸入數據已進入管道
		writer->join(); // 等到 Writer 完成任務-> 所有預期輸出已安全保存
		return 0;
		// ========= main實作結束 =========
	}
	```

## Experiment

以下實驗，採用以下固定環境：
> - Input size：200
> - Producer threads：4
> - ConsumerController：啟動且自動調整 consumer 數量

### 1. Different values of `CONSUMER_CONTROLLER_CHECK_PERIOD`.
實驗測試數值：本實驗針對 CHECK_PERIOD 進行了從 5ms 到 50s 的極端掃描（相差 10,000 倍），選擇四個具有代表性的週期。

分析：
 1. `Sys Time` 極低：證實實作有效將內核開銷最小化。這顯示系統在動態調整執行緒時具備穩定性，避免了頻繁建立 / 銷毀執行緒帶來的系統負擔。
 2. `User Time > Real Time`：代表 CPU 多核並行運算，它們都在並行運算。
 3. `Real Time` 增加檢查頻率也無法進一步縮短 Real Time 時，說明系統的瓶頸在於硬體的運算能力（CPU-bound）。

[test測試](#3-test-0001-差異特點) 差異：
 - Test 00 (產銷平衡)：Queue 長度極穩定，控制器「動與不動」結果相同。
 - Test 01 (產銷波動)：雖然有負載起伏，但 ％ 門檻提供了足夠的緩衝空間。即便 50 秒檢查一次，緩衝空間也足以吸收短暫的堆積，避免溢位。
<ul>

`Test 00`：Benchmark Stability

| Check Period | Real  | User  | Sys Time |
|--------------|-----------|-----------|----------|
| 5,000 μs | 7.778s | 15.448s | 0.008s |
| 100,000 μs | 7.782s | 15.455s | 0.005s |
| 1,000,000 μs（baseline） | 7.823s | 15.536s | 0.010s |
| 50,000,000 μs | 7.782s | 15.464s | 0.005s |


`Test 01`：Dynamic Stress Test

| Check Period | Real  | User  | Sys Time |
|--------------|-----------|-----------|----------|
| 5,000 μs | 13.962s | 20.868s | 0.005s |
| 100,000 μs | 13.937s | 20.809s | 0.011s |
| 1,000,000 μs （baseline） | 13.992s | 20.909s | 0.005s |
| 50,000,000 μs | 13.950s | 20.846s | 0.005s |
</ul>


### 2. Different values of `CONSUMER_CONTROLLER_LOW_THRESHOLD_PERCENTAGE` and `CONSUMER_CONTROLLER_HIGH_THRESHOLD_PERCENTAGE`.

分析：
 1. `Stability`：在不同門檻組合下，Sys Time 皆維持在低且穩定的量級（0.004s–0.010s），顯示百分比式 Threshold 對系統排程負擔不敏感，具備良好的穩定性

 2. `Throughput`：各組 Threshold 的 Real Time 差異有限，表示在固定 Queue 條件下，調整門檻比例對整體 Throughput 影響不大
 
 4. 在 `Test 01` 動態壓力測試中，20 / 80（Baseline）展現了最低的 Sys Time (0.004s)。這顯示此門檻區間能有效平衡負載波動，在維持最大計算效率的同時，將執行緒調度頻率降至最低。

<ul>

|Threshold (%)|Test	|Real	|User	|Sys Time|
|--------------|-------|-----------|-----------|----------|
|10 / 90|00	|7.776s	|15.438s|	0.007s|
|10 / 90|01|	13.961s|	20.841s|	0.007s	|
|20 / 80（	Baseline ）|00 |	7.823s|	15.536s	|0.010s	|
|20 / 80（	Baseline ）|01| 13.944s|	20.828s|	0.004s	|
|30 / 60|00	|7.776s	|15.440s|	0.007s	|
|30 / 60|01|	13.985s|	20.905s|	0.005s	|
</ul>



### 3. Different values of `WORKER_QUEUE_SIZE`.

將 WORKER_QUEUE_SIZE 設為四種不同大小：
當 `WORKER_QUEUE_SIZE = 100`，queue 足夠大，可以避免嚴重 blocking，但 producer 仍然偶爾會等待 consumer，導致 user 等待時間較長。
`WORKER_QUEUE_SIZE = 200` 時，producer 和 consumer 運作流暢，從而降低了 user 等待時間。
`WORKER_QUEUE_SIZE = 1000` 時，producer 幾乎不會阻塞，消費者控制器也不會頻繁地進行擴大或縮小。當 `WORKER_QUEUE_SIZE = 4000` 時，效能下降，由於 queue 過大，consumer 控制器反應緩慢，無法跟上 producer

因此，適中的 WORKER_QUEUE_SIZE（約 1000）能夠在阻塞行為和控制器回應速度之間取得最佳平衡

- real (Wall-clock Time): 按下 Enter 到程式跑完過了幾秒
- user (CPU Time in User Mode): CPU 在跑程式碼（Transfo`WORKER_QUEUE_SIZE = 200` 時）所花費總時間，在多執行緒程式中，這是所有執行緒時間的總和
- sys (CPU Time in Kernel Mode): CPU 處理系統呼叫的時間（例如：讀寫檔案、mutex_lock 上鎖、cond_wait 等待、建立執行緒）

> `time ./main 200 tests/00.in tests/00.out`：以下使用此指令執行主程式，並量測程式執行時間

| WORKER_QUEUE_SIZE | real / user / sys time|
| ----------------- | -------- |
| 100 | 0m9.654s / 0m20.276s / 0m0.013s |
| 200 (預設) | 0m9.917s / 0m18.587s / 0m0.004s | 
| 1000 | 0m7.825s / 0m15.042s / 0m0.005s |
| 4000 | 0m10.021s / 0m20.672s / 0m0.013s |

**注意事項**

- `機制調整 / Threshold Mechanism Analysis：`

<ul>在實驗初期雖通過 public test，但後續發現程式碼誤將 20 / 80 作為固定 Threshold；後期已修正為以百分比形式，依 WorkingQueueSize 動態計算。由於前後採用不同 Threshold 機制（固定值 vs. 百分比），因此產生兩組實驗數據，並於此分析中分別比較其系統行為差異。

| WORKER_QUEUE_SIZE | real / user / sys time（s）|
| ----------------- | -------- |
| 100 | 7.806s / 15.496s / 0.010s |
| 200 (預設) | 7.771s / 15.435s / 0.006s | 
| 1000 |  7.777s / 15.462s / 0.005s |
| 4000 | 7.780s / 15.441s / 0.008s |

>關於 Real Time 的可比性限制：
由於此實驗於不同硬體環境下執行，Real Time 易受 CPU 與背景程序影響，僅作輔助參考；相較之下，Sys Time 在不同硬體間具有較高可比性。


分析：
- 固定閾值（Threshold Trap）：在大型 Queue 下失去尺度意義，易過早觸發擴張，造成執行緒爆增與 context switching，導致 Sys Time 非線性上升。
- 百分比閾值（Linear Scalability）：Queue Size 由 1000 擴至 4000 時，Sys Time 呈現近似等比例成長，未出現突增，顯示其具備較佳的可擴展性與系統穩定性。
- WORKER_QUEUE_SIZE 只有 100時，sys time 都是最高，Queue 越小，系統管理成本越高。</ul>

### 4. What happens if `WRITER_QUEUE_SIZE` is very small?

`WRITER_QUEUE_SIZE = 1000` 時，Writer Queue 空間偏小 Consumer 容易因 enqueue 阻塞，當 Output Queue 塞滿時，Consumer thread 必須等待 Writer 寫出資料才能繼續 enqueue，導致 user time 偏高 (表示大量 thread 在等待)。
`WRITER_QUEUE_SIZE = 4000` 有整體最佳表現，Writer Queue 足夠大，Consumer 不會因 enqueue 而等待，Consumer 速度平穩，Worker Queue 不會反向塞住。
`WRITER_QUEUE_SIZE = 10000`，不再提供額外效益，queue 太大可能導致 cache locality 下降，enqueue/dequeue 操作需要接觸較分散的記憶體位置，造成 CPU cache hit rate 降低，最後導致 sys time 稍微升高


| WRITER_QUEUE_SIZE | real / user / sys time|
| ----------------- | -------- |
| 1000 | 0m10.112s / 0m18.670s / 0m0.013s |
| 4000 (預設) | 0m8.290s / 0m14.949s / 0m0.003s | 
| 10000 | 0m8.626s / 0m15.715s / 0m0.024s|


### 5. What happens if `READER_QUEUE_SIZE` is very small?

當 `READER_QUEUE_SIZE = 50`，Reader 很快填滿 queue，Producer threads 無法持續取得 item，CPU 利用率下降，user time 較高 (代表 thread 間的等待、context switching 稍微增加)
`READER_QUEUE_SIZE = 200` 下提供最佳效能，Reader 可以充分預讀，Producer 得以全速運作。
`READER_QUEUE_SIZE = 1000`，大型 queue 造成額外的記憶體壓力與 cache miss，導致 sys time、user time 略微上升

| READER_QUEUE_SIZE | real / user / sys time|
| ----------------- | -------- |
| 50 | 0m8.637s / 0m15.713s / 0m0.004s |
| 200 (預設) | 0m7.842s / 0m15.141s / 0m0.001s | 
| 1000 | 0m8.503s / 0m15.456s / 0m0.014s |



## Test report
### 1. `./grade-pthread-public` 

跑所有 public testcases、產生 transformer、執行 main、執行 verify，通過

<p align="center"><img src="grade-pthread-public.png" alt="" width="500"></p>

### 2. `python3 auto_gen + ./main + verify.py` 手動測試
- Flow
	- `python3 scripts/auto_gen_transformer.py --input tests/00_spec.json --output transformer.cpp` : 根據 json 規格生成 transform functions  必須先做這一步才能 compile
	- `make clean` `make main`: 清除舊物件檔、建立作業的編譯環境
	- `./main 200 tests/00.in tests/00.out`: 執行程式，200 行作為 input 長度(Reader 會讀 200 行)，測試輸入：tests/00.in、輸出：tests/00.out
	- `python3 scripts/verify.py --output tests/00.out --answer tests/00.ans`: 驗證 output，verify 程式會把 output（tests/00.out）
	跟正確答案（tests/00.ans）比較



<p align="center"><img src="verify.png" alt="" width="800"></p>

### 3. Test 00/01 差異特點
- `Test 00`：靜態穩定測試
   - 設定特點：Producers與Consumers的運算工作量是 1:1。
   - 實際狀況：資料產生速度與處理速度相等，Queue 幾乎保持穩定。
   - Worker Queue 表現：長度穩定，波動極小。
   - 目的：驗證程式在理想環境下的最大處理效能。

- `Test 01`：動態波動測試
   - 設定特點：Producers與Consumer的速度不對稱，且會變換階段\
      - 階段 A：Producers超快，Consumer很慢 → Queue 會突然暴增
      - 階段 B：Consumer變快，Producers變慢 → Queue 會瞬間清空
   - 實際狀況：這模擬了現實中突然湧入的大量流量（Burst Traffic）
      - Worker Queue 表現：劇烈波動，挑戰 Queue 管理策略。
   - 目的：測試 ConsumerController 是否夠聰明
      - Queue 暴增時，能否快速增加 Consumers
      - Queue 沒事時，能否迅速減少 Consumers，以節省 CPU 資源

## Difficulties
### 1. `transformer.cpp` 理解：

很難想像這個作業一開始的 transformer 是怎麼做的，所以花了些時間研究了一下在幹嘛，整體來說可以把這個作業想像程式工廠的流水線：

- Item (資料包) = 一個便當盒
- Reader = 進貨員
- Producer = 備料師傅（切菜）、Input Queue (備料輸送帶)、Worker Queue (烹飪輸送帶)
- Consumer = 廚師（炒菜）、Output Queue (出貨輸送帶)
- Writer = 出貨員（打包）
- Queue = 輸送帶（暫存區）

<p align="center"><img src="images/architecture-diagram.png" alt="" width="800"></p>

Input File 裡面包含了許多待處理資料 (item)，Reader Thread 從檔案讀一行數據 放到 Input Queue，Producer Threads 從 Input Queue 拿一個 Item，做第一次 Transform (對數值進行數學運算)，做完放到 Worker Queue，Consumer Threads 會從 Worker Queue 拿一個半成品 Item 做第二次 Transform，做完放到 Output Queue，Writer Thread 從 Output Queue 拿到最終成品，寫入 Output File


> Item 包含 Key、Value 和 Opcode，Transform 在真實世界是為了執行某個工作 (壓縮圖片 or 加密資料。在本作業中 Transform 純粹是為了消耗 CPU 時間，如果不做運算，資料瞬間就傳完，也測不出多執行緒的效果，因 Race condition 或 Deadlock 都不會發生)
> - Key: 識別用 index
> - Item: 要被處理的內容
> - Opcode: 決定要用哪種 transform。`auto_gen_transformer.py` 會根據 `spec.json` 自動產生 transform 函式

本作業重點在 「如何安全地把資料放進 Queue」、「如何安全地拿出來」 以及 「如何根據 Queue 的長度動態調整工人數量」


## Contributions

| 工作項目  | 陳俞靜  | 蔡宛秦  |
| :--------------- | :--------------- | :------------ |
|實作 / 報告 | -|- |
| TSQueue,Producer,Writer| |V |
| Consumer, ConsumerController, main|V | |
| Experiment|- |- |
| WRITER_QUEUE_SIZE, READER_QUEUE_SIZE| | V|
|WORKER_QUEUE_SIZE|V|V|
| CONTROLLER_CHECK_PERIOD, THRESHOLD_PERCENTAGE| V| |
|Test|V|V|
|Difficulties||V|
