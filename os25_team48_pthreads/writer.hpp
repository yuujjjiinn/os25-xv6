#include <fstream>
#include "thread.hpp"
#include "ts_queue.hpp"
#include "item.hpp"

#ifndef WRITER_HPP
#define WRITER_HPP

class Writer : public Thread {
public:
	// constructor
	Writer(int expected_lines, std::string output_file, TSQueue<Item*>* output_queue);

	// destructor
	~Writer();

	virtual void start() override;
private:
	// the expected lines to write,
	// the writer thread finished after output expected lines of item
	int expected_lines;

	std::ofstream ofs;
	TSQueue<Item*> *output_queue;

	// the method for pthread to create a writer thread
	static void* process(void* arg);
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
	pthread_create(&t, 0, Writer::process, (void*)this);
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
