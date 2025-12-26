#include <pthread.h>
#include "thread.hpp"
#include "ts_queue.hpp"
#include "item.hpp"
#include "transformer.hpp"

#ifndef PRODUCER_HPP
#define PRODUCER_HPP

class Producer : public Thread {
public:
	// constructor
	Producer(TSQueue<Item*>* input_queue, TSQueue<Item*>* worker_queue, Transformer* transfomrer);

	// destructor
	~Producer();

	virtual void start();
private:
	TSQueue<Item*>* input_queue;
	TSQueue<Item*>* worker_queue;

	Transformer* transformer;

	// the method for pthread to create a producer thread
	static void* process(void* arg);
};

Producer::Producer(TSQueue<Item*>* input_queue, TSQueue<Item*>* worker_queue, Transformer* transformer)
	: input_queue(input_queue), worker_queue(worker_queue), transformer(transformer) {
}

Producer::~Producer() {}

void Producer::start() {
	// TODO: starts a Producer thread // ADD
	pthread_create(&t, nullptr, Producer::process, this);
}

void* Producer::process(void* arg) {
	// TODO: implements the Producer's work // ADD
	Producer* producer = static_cast<Producer*>(arg);
	while (true) {
        Item* item = producer->input_queue->dequeue(); // 1. 從 Input Queue 取出資料 (如果空了會自動 wait)

        // transformer->producer_transform(opcode, value)
        item->val = producer->transformer->producer_transform(item->opcode, item->val); // 2. 進行轉換 (只轉換 value，不改 opcode 與 key)

        producer->worker_queue->enqueue(item); // 3. 將處理好的資料放入 Worker Queue
    }
    
    return nullptr;
}

#endif // PRODUCER_HPP
