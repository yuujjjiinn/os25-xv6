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
	// constructor
	ConsumerController(
		TSQueue<Item*>* worker_queue,
		TSQueue<Item*>* writer_queue,
		Transformer* transformer,
		int check_period,
		int low_threshold,
		int high_threshold
	);

	// destructor
	~ConsumerController();

	virtual void start();

private:
	std::vector<Consumer*> consumers;

	TSQueue<Item*>* worker_queue;
	TSQueue<Item*>* writer_queue;

	Transformer* transformer;
	
	pthread_mutex_t mutex;

	// Check to scale down or scale up every check period in microseconds.
	int check_period;
	// When the number of items in the worker queue is lower than low_threshold,
	// the number of consumers scaled down by 1.
	int low_threshold;
	// When the number of items in the worker queue is higher than high_threshold,
	// the number of consumers scaled up by 1.
	int high_threshold;

	static void* process(void* arg);
};

// Implementation start

ConsumerController::ConsumerController(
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
	pthread_mutex_init(&mutex, nullptr);
}

ConsumerController::~ConsumerController() {pthread_mutex_destroy(&mutex);}

void ConsumerController::start() {
	// TODO: starts a ConsumerController thread
	
	//// baseline: 至少先有 1 個 consumer
    Consumer* c = new Consumer(worker_queue, writer_queue, transformer);
    c->start();
    pthread_mutex_lock(&mutex);
    consumers.push_back(c);
    pthread_mutex_unlock(&mutex);

	pthread_create(&t, nullptr, ConsumerController::process, this);

}

void* ConsumerController::process(void* arg) {
	// TODO: implements the ConsumerController's work
	ConsumerController* controller = static_cast<ConsumerController*>(arg);

	while(true){
		int current_size = controller->worker_queue->get_size(); // 取得目前 Worker Queue 大小

		// Worker Queue size exceeds high_threshold, create a new Consumer thread.
		if (current_size > controller->high_threshold) {
			Consumer* new_consumer = new Consumer(
				controller->worker_queue,
				controller->writer_queue,
				controller->transformer
			);
			new_consumer->start(); // 啟動新的消費者執行緒

			pthread_mutex_lock(&controller->mutex);
			controller->consumers.push_back(new_consumer);
			pthread_mutex_unlock(&controller->mutex);
		}
			// 如果 Queue 大小小於低門檻，且有消費者在運作，則縮減一個消費者
		else if (current_size < controller->low_threshold && controller->consumers.size() > 1) {
			pthread_mutex_lock(&controller->mutex);
			Consumer* consumer_to_remove = controller->consumers.back();
			controller->consumers.pop_back();
			pthread_mutex_unlock(&controller->mutex);

			consumer_to_remove->cancel(); // 取消該消費者執行緒
			consumer_to_remove->join();   // 等待該執行緒結束
		}
		usleep(controller->check_period); // 等待下一次檢查週期
	}

return nullptr;
}



#endif // CONSUMER_CONTROLLER_HPP
