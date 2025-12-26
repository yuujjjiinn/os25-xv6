#include <assert.h>
#include <stdlib.h>
#include "ts_queue.hpp"
#include "item.hpp"
#include "reader.hpp"
#include "writer.hpp"
#include "producer.hpp"
#include "consumer_controller.hpp"

#define READER_QUEUE_SIZE 200
#define WORKER_QUEUE_SIZE 200
#define WRITER_QUEUE_SIZE 4000
#define CONSUMER_CONTROLLER_LOW_THRESHOLD_PERCENTAGE 20
#define CONSUMER_CONTROLLER_HIGH_THRESHOLD_PERCENTAGE 80
#define CONSUMER_CONTROLLER_CHECK_PERIOD 1000000

int main(int argc, char** argv) {
	assert(argc == 4);

	int n = atoi(argv[1]);
	std::string input_file_name(argv[2]);
	std::string output_file_name(argv[3]);

	// TODO: implements main function

	// 系統初始化
	TSQueue<Item*>* input_queue = new TSQueue<Item*>(READER_QUEUE_SIZE);
	TSQueue<Item*>* worker_queue = new TSQueue<Item*>(WORKER_QUEUE_SIZE);
	TSQueue<Item*>* output_queue = new TSQueue<Item*>(WRITER_QUEUE_SIZE);

	Transformer* transformer = new Transformer();

	// 創建與啟動執行緒
	Reader* reader = new Reader(n, input_file_name, input_queue);
    reader->start();

	Producer* producer = new Producer(input_queue, worker_queue, transformer);
    producer->start();

	int low_count  = WORKER_QUEUE_SIZE * CONSUMER_CONTROLLER_LOW_THRESHOLD_PERCENTAGE / 100;
	int high_count = WORKER_QUEUE_SIZE * CONSUMER_CONTROLLER_HIGH_THRESHOLD_PERCENTAGE / 100;


	ConsumerController* controller = new ConsumerController(
        worker_queue,
        output_queue,
        transformer,
        CONSUMER_CONTROLLER_CHECK_PERIOD,
        low_count,
        high_count
    );
    controller->start();

	Writer* writer = new Writer(n, output_file_name, output_queue);
    writer->start();
	
	// Main Loop
	reader->join();
	writer->join();


	return 0;
}
