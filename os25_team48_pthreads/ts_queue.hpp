#include <pthread.h>

#ifndef TS_QUEUE_HPP
#define TS_QUEUE_HPP

#define DEFAULT_BUFFER_SIZE 200

template <class T>
class TSQueue {
public:
	// constructor
	TSQueue();

	explicit TSQueue(int max_buffer_size);

	// destructor
	~TSQueue();

	// add an element to the end of the queue
	void enqueue(T item);

	// remove and return the first element of the queue
	T dequeue();

	// return the number of elements in the queue
	int get_size();
private:
	// the maximum buffer size
	int buffer_size;
	// the buffer containing values of the queue
	T* buffer;
	// the current size of the buffer
	int size;
	// the index of first item in the queue
	int head;
	// the index of last item in the queue
	int tail;

	// pthread mutex lock
	pthread_mutex_t mutex;
	// pthread conditional variable
	pthread_cond_t cond_enqueue, cond_dequeue;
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
    pthread_mutex_destroy(&mutex);
    pthread_cond_destroy(&cond_enqueue);
    pthread_cond_destroy(&cond_dequeue);
}

template <class T>
void TSQueue<T>::enqueue(T item) {
	// TODO: enqueues an element to the end of the queue // ADD
	pthread_mutex_lock(&mutex);

    // 如果 Queue 滿了，必須等待 cond_enqueue (代表有人執行了 dequeue 釋出空間，叫我可以 enqueue 了)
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
T TSQueue<T>::dequeue() {
	// TODO: dequeues the first element of the queue // ADD
	pthread_mutex_lock(&mutex);

	// 如果 Queue 空了，必須等待 cond_dequeue (代表有人執行了 enqueue 放入資料，叫我可以 dequeue 了)
	while (size == 0) {
		pthread_cond_wait(&cond_dequeue, &mutex);
	}

	T item = buffer[head]; // 取得資料
	head = (head + 1) % buffer_size; // 移動頭端索引
	size--;

	pthread_cond_signal(&cond_enqueue); // 通知正在等 enqueue 的人可以放了

	pthread_mutex_unlock(&mutex);
	return item;
}

template <class T>
int TSQueue<T>::get_size() {
	// TODO: returns the size of the queue // ADD
	pthread_mutex_lock(&mutex);
    int current_size = size;
    pthread_mutex_unlock(&mutex);
    return current_size;
}

#endif // TS_QUEUE_HPP
