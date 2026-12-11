/*!
 * \file MpscRing.hpp
 * \project	WonderTrader
 *
 * \brief 预分配的有界无锁队列, 多生产者、单消费者
 *
 * 生产者写入时不分配内存、不加锁、不做系统调用; 队列满了 try_push 返回 false, 由调用方决定怎么处理。
 * 每个格子带一个序号: 序号等于写入位置时可写, 等于写入位置+1 时可读, 读完以后加上容量留给下一圈。
 */
#pragma once
#include <atomic>
#include <memory>
#include <mutex>
#include <vector>
#include <stdint.h>

template<typename T, uint64_t N>
class MpscRing
{
	static_assert(N >= 2 && (N & (N - 1)) == 0, "capacity must be a power of 2");

	struct Slot
	{
		std::atomic<uint64_t>	_seq;
		T						_item;
	};

public:
	MpscRing() : _slots(new Slot[N]), _head(0), _tail(0)
	{
		for (uint64_t i = 0; i < N; i++)
			_slots[i]._seq.store(i, std::memory_order_relaxed);
	}

	MpscRing(const MpscRing&) = delete;
	MpscRing& operator=(const MpscRing&) = delete;

	/*
	 *	写入一格, fill(T&) 在格子里原地填数据
	 *	队列满了返回 false
	 */
	template<typename Fill>
	bool try_push(Fill&& fill)
	{
		uint64_t pos = _head.load(std::memory_order_relaxed);
		for (;;)
		{
			Slot& slot = _slots[pos & (N - 1)];
			uint64_t seq = slot._seq.load(std::memory_order_acquire);
			int64_t dif = (int64_t)seq - (int64_t)pos;
			if (dif == 0)
			{
				if (_head.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed))
				{
					fill(slot._item);
					slot._seq.store(pos + 1, std::memory_order_release);
					return true;
				}
			}
			else if (dif < 0)
			{
				return false;
			}
			else
			{
				pos = _head.load(std::memory_order_relaxed);
			}
		}
	}

	/*
	 *	取出当前能读的全部格子, 每格调用一次 consume(const T&)
	 *	只能由同一个线程调用
	 */
	template<typename Consume>
	uint64_t drain(Consume&& consume)
	{
		uint64_t cnt = 0;
		for (;;)
		{
			Slot& slot = _slots[_tail & (N - 1)];
			if (slot._seq.load(std::memory_order_acquire) != _tail + 1)
				break;

			consume(slot._item);
			slot._seq.store(_tail + N, std::memory_order_release);
			_tail++;
			cnt++;
		}
		return cnt;
	}

	/*
	 *	已经被占下的写入位置, 和已经读到的位置; readPos 只能由消费者线程调用
	 */
	uint64_t writePos() const { return _head.load(std::memory_order_relaxed); }
	uint64_t readPos() const { return _tail; }

private:
	std::unique_ptr<Slot[]>	_slots;
	alignas(64) std::atomic<uint64_t>	_head;	//生产者共享的写入位置
	alignas(64) uint64_t	_tail;	//只有消费者线程读写
};

/*
 *	在 MpscRing 上加一层溢出列表: 环满了不丢数据, 转存到加锁的列表里, 同一个生产者写入的顺序不变
 *	平时只多读一次 _spilling 标记; 只有消费者长时间没来取时才会加锁和分配内存
 */
template<typename T, uint64_t N>
class SpillRing
{
public:
	SpillRing() : _spilling(false) {}

	template<typename Fill>
	void push(Fill&& fill)
	{
		//溢出期间一律写列表, 否则新数据会排到列表里旧数据的前面
		if (!_spilling.load(std::memory_order_relaxed) && _ring.try_push(fill))
			return;

		T item;
		fill(item);
		std::lock_guard<std::mutex> lock(_mtx);
		_spill.push_back(item);
		_spilling.store(true, std::memory_order_relaxed);
	}

	/*
	 *	取出全部数据, 只能由同一个线程调用
	 */
	template<typename Consume>
	uint64_t drain(Consume&& consume)
	{
		uint64_t cnt = _ring.drain(consume);
		if (!_spilling.load(std::memory_order_relaxed))
			return cnt;

		{
			//列表里的数据入列之前, 同一个生产者可能还有更早的数据在环里, 要先把环取到这个位置
			std::lock_guard<std::mutex> lock(_mtx);
			uint64_t target = _ring.writePos();
			cnt += _ring.drain(consume);

			//有别的生产者占了格子还没写完, 后面的数据取不到, 这次先不动列表, 下次再取, 否则顺序会反
			if (_ring.readPos() < target)
				return cnt;

			_batch.swap(_spill);
			_spilling.store(false, std::memory_order_relaxed);
		}

		for (const T& item : _batch)
			consume(item);
		cnt += _batch.size();
		_batch.clear();
		return cnt;
	}

private:
	MpscRing<T, N>		_ring;
	std::atomic<bool>	_spilling;
	std::mutex			_mtx;
	std::vector<T>		_spill;
	std::vector<T>		_batch;		//只有消费者用
};
