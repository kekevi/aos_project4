#pragma once

#include <grpcpp/grpcpp.h>
#include <stdexcept>
#include <chrono>
#include <thread>
#include <random>
#include <functional>
#include <mr_task_factory.h>
#include "mr_tasks.h"
#include "masterworker.pb.h"
#include "masterworker.grpc.pb.h"
#include "constants.h"

using masterworker::MasterService;
static inline void random_sleep_ms(unsigned long min_ms, unsigned long max_ms);

class MasterClient {
	public:
		MasterClient(const std::string& host)
		: host_(host) {
			channel_ = grpc::CreateChannel(host_, grpc::InsecureChannelCredentials());
			stub_ = MasterService::NewStub(channel_);
		}

		masterworker::Task GetTask(const std::string& worker_id) {
			auto info = build_worker_info(worker_id);
			masterworker::GetTaskRequest req;
			req.mutable_info()->set_id(worker_id);

			masterworker::GetTaskResponse res;
			auto context = build_context();
			grpc::Status status = stub_->GetTask(context.get(), req, &res);

			if (status.ok()) {
				return res.task();
			} else {
				std::cerr << "GetTask failed: " << status.error_code() << ": " << status.error_message() << std::endl;
				throw std::runtime_error("GetTask grpc client failure");
			}
		}

		masterworker::NotifyProgressResponse_Action NotifyProgress(
			const std::string& worker_id, 
			const int task_id, 
			masterworker::NotifyProgressRequest::Progress progress
		) {
			auto info = build_worker_info(worker_id);
			masterworker::NotifyProgressRequest req;
			req.mutable_info()->set_id(worker_id);
			req.set_task_id(task_id);
			req.set_progress(progress);

			masterworker::NotifyProgressResponse res;
			auto context = build_context();
			grpc::Status status;
			try {
				status = stub_->NotifyProgress(context.get(), req, &res);
			} catch (std::exception& e) {
				std::cerr << "Failed to NotifyProgress due to: " << e.what() << ". Assuming stop action." << std::endl;
				return masterworker::NotifyProgressResponse::ACTION_STOP;
			}

			if (status.ok()) {
				return res.action();
			} else {
				std::cerr << "NotifyProgress failed: " << status.error_code() << ": " << status.error_message() << std::endl;
				throw std::runtime_error("NotifyProgress grpc client failure");
			}
		}
	
	private:
		std::string host_;
		std::shared_ptr<grpc::Channel> channel_;
		std::unique_ptr<MasterService::Stub> stub_;

		masterworker::WorkerInfo build_worker_info(const std::string& worker_id) {
			masterworker::WorkerInfo info;
			info.set_id(worker_id);
			return info;
		}

		std::unique_ptr<grpc::ClientContext> build_context() {
			auto ctx = std::make_unique<grpc::ClientContext>();
			ctx.get()->set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(RPC_TIMEOUT_MS));
			return ctx;
		}
};


/* CS6210_TASK: Handle all the task a Worker is supposed to do.
	This is a big task for this project, will test your understanding of map reduce */
class Worker {

	public:
		/* DON'T change the function signature of this constructor */
		Worker(std::string ip_addr_port);

		/* DON'T change this function's signature */
		bool run();

	private:
		/* NOW you can add below, data members and member functions as per the need of your implementation*/
		std::string worker_id_;
		MasterClient client_;

		enum class Completion {
			Running,
			Succeeded,
			Failed
		};

		void notify_progress(const masterworker::Task& task, const std::atomic<Completion>& complete, std::atomic<bool>& terminate);
		std::thread spawn_execution_thread(const masterworker::Task& task, std::atomic<Completion>&complete, const std::atomic<bool>& terminate);
		void run_map_task(const masterworker::Task& task, const std::atomic<bool>& terminate);
		void run_reduce_task(const masterworker::Task& task, const std::atomic<bool>& terminate);
};


/* CS6210_TASK: ip_addr_port is the only information you get when started.
	You can populate your other class data members here if you want */
Worker::Worker(std::string ip_addr_port): worker_id_(ip_addr_port), client_(std::string(MASTER_HOST)) {
	std::cout << "Worker started on " << ip_addr_port << ".\n";
}

extern std::shared_ptr<BaseMapper> get_mapper_from_task_factory(const std::string& user_id);
extern std::shared_ptr<BaseReducer> get_reducer_from_task_factory(const std::string& user_id);

/* CS6210_TASK: Here you go. once this function is called your woker's job is to keep looking for new tasks 
	from Master, complete when given one and again keep looking for the next one.
	Note that you have the access to BaseMapper's member BaseMapperInternal impl_ and 
	BaseReduer's member BaseReducerInternal impl_ directly, 
	so you can manipulate them however you want when running map/reduce tasks*/
bool Worker::run() {
	/*
	Outline: worker pulls from master model

	1. start grpc client and bind to master (NOTE: assume fixed localhost:port for master)
	2. start state machine loop:
	3. response = master.GetTask
	    a. response.task_type is none? ==> sleep T ms
		b. response.task_type is map or reduce task? ==> new thread with map()/reduce() with response.args
	4. worker's main thread:
	    - routinely calls master.NotifyProgress (if thread is still up and running)
		- handles timeout logic for killing child thread if it takes too long
	*/
	while (true) {
		masterworker::Task task;
		try {
			task = client_.GetTask(worker_id_);
		} catch (const std::exception& e) {
			std::cerr << "Master unreachable due to:" << e.what() << ". Retrying..." << std::endl;
			random_sleep_ms(WORKER_RECONNECT_MS, WORKER_RECONNECT_MS);
			continue;
		}
		auto task_type = task.task_type();
		
		switch (task_type) {
			case masterworker::Task::TASK_TYPE_NONE: {
				random_sleep_ms(LOWER_HB_MS, UPPER_HB_MS);
				break;
			}
			case masterworker::Task::TASK_TYPE_MAP:
			case masterworker::Task::TASK_TYPE_REDUCE: {
				std::atomic<Completion> complete{Completion::Running};
				std::atomic<bool> terminate{false};
				auto thread = spawn_execution_thread(task, complete, terminate);
				notify_progress(task, complete, terminate);
				thread.join();
				break;
			}
			default:
				std::cerr << "Unknown TaskType of '" << task_type << "' received. Continuing..." << std::endl;
				random_sleep_ms(LOWER_HB_MS, UPPER_HB_MS);
				break;
		}
	}
	return true; // minor todo: actually have run not inf loop
}

void Worker::notify_progress(const masterworker::Task& task, const std::atomic<Completion>& complete, std::atomic<bool>& terminate) {
	// TODO: add outline
	const bool has_timeout = task.timeout_ms() > 0;
	const auto timeout_ts = std::chrono::steady_clock::now() + std::chrono::milliseconds(task.timeout_ms());

	while (complete.load(std::memory_order_acquire) == Completion::Running && !terminate.load(std::memory_order_acquire)) {
		if (has_timeout && std::chrono::steady_clock::now() >= timeout_ts) {
			terminate.store(true, std::memory_order_release);
			return;
		}

		auto response = client_.NotifyProgress(worker_id_, task.id(), masterworker::NotifyProgressRequest::PROGRESS_WORKING);
		if (response == masterworker::NotifyProgressResponse::ACTION_STOP) {
			terminate.store(true, std::memory_order_release);
			// optional todo: send terminated signal
			return;
		}
		random_sleep_ms(LOWER_HB_MS, UPPER_HB_MS);
	}
	
	if (!terminate.load(std::memory_order_acquire)) {
		Completion completed_status = complete.load(std::memory_order_acquire);
		masterworker::NotifyProgressResponse_Action response;
		if (completed_status == Completion::Succeeded) {
			response = client_.NotifyProgress(worker_id_, task.id(), masterworker::NotifyProgressRequest::PROGRESS_COMPLETED);
		} else {
			response = client_.NotifyProgress(worker_id_, task.id(), masterworker::NotifyProgressRequest::PROGRESS_FAILED);
		}
		// TODO: potential race condition between termination and completion happening at same time
		std::cout << "Task " << task.id() << " completed with action response " << response << std::endl;
	}
}

std::thread Worker::spawn_execution_thread(const masterworker::Task& task, std::atomic<Completion>&complete, const std::atomic<bool>& terminate) {
  return std::thread([this, task = std::move(task), &complete, &terminate]() mutable {
	// random_sleep_ms(10,6000); // uncomment to test slow workers
	bool ok = false;
	try {
		if (task.task_type() == masterworker::Task::TASK_TYPE_MAP) {
		  	run_map_task(task, terminate);
		} else if (task.task_type() == masterworker::Task::TASK_TYPE_REDUCE) {
		  	run_reduce_task(task, terminate);
		} else {
			throw std::runtime_error("Attempted to execute unknown task type of " + task.task_type());
		}
		ok = true;
	} catch (const std::exception& e) {
		std::cerr << "execution thread: Failed execution: " << e.what() << std::endl;
		complete.store(Completion::Failed, std::memory_order_release);
	} catch (...) {
		std::cerr << "execution thread: Unknown exception occurred" << std::endl;
		complete.store(Completion::Failed, std::memory_order_release);
	}

    if (ok && !terminate.load(std::memory_order_acquire)) {
      	complete.store(Completion::Succeeded, std::memory_order_release);
    }
  });
}

void Worker::run_map_task(const masterworker::Task& task, const std::atomic<bool>& terminate) {
	const auto& map_args = task.map_args();
	const auto map_id = map_args.map_id();
	const auto n_reducers = map_args.n_reducers();
	const auto& intermediate_directory = map_args.intermediate_directory();

	auto mapper = get_mapper_from_task_factory(task.task_name());
	if (!mapper) {
		throw std::runtime_error("No mapper defined for name '" + task.task_name() + "'");
	}

	mapper->impl_->Init(task.id(), map_id, n_reducers, intermediate_directory);

	for (const auto& shard : map_args.file_shards()) {
		if (terminate.load(std::memory_order_acquire)) {
			break; 
		}

		std::ifstream file(shard.path(), std::ios::in | std::ios::binary);
		if (!file.is_open()) {
			throw std::runtime_error("Failed to open shard file: " + shard.path());
		}

		if (shard.start() > 0) {
			file.seekg(shard.start(), std::ios::beg);
		}

		size_t pos = shard.start();
		std::string line;
		while (pos < shard.end() && std::getline(file, line)) {
			if (terminate.load(std::memory_order_acquire)) {
				break; 
			}
			pos += line.size() + 1;   // count the '\n' before any '\r' stripping
			if (!line.empty() && line.back() == '\r') line.pop_back();
			mapper->map(line);
		}
	}

	if (!terminate.load(std::memory_order_acquire)) {
		mapper->impl_->Commit();
	}
}

void Worker::run_reduce_task(const masterworker::Task& task, const std::atomic<bool>& terminate) {
	const auto& reduce_args = task.reduce_args();
	const auto reduce_id = reduce_args.reduce_id();
	const auto n_shards = reduce_args.n_shards();
	const auto& out_directory = reduce_args.out_directory();
	const auto& intermediate_directory = reduce_args.intermediate_directory();

	auto reducer = get_reducer_from_task_factory(task.task_name());
	if (!reducer) {
		throw std::runtime_error("No reducer defined for name '" + task.task_name() + "'");
	}

	// get all the im_files
	std::vector<std::string> im_files;
	for (size_t i = 0; i < n_shards; i++) {
		im_files.push_back(std::filesystem::path(intermediate_directory) / ("m" + std::to_string(i) + "_r" + std::to_string(reduce_id)));
	}

	// read all im_files to list of values for each key
	std::map<std::string, std::vector<std::string>> grouped_values; // apparently this is kept sorted
	for (const auto& im_file : im_files) {
		if (terminate.load(std::memory_order_acquire)) {
			break; 
		}

		std::ifstream file(im_file, std::ios::in | std::ios::binary);
		if (!file.is_open()) {
			throw std::runtime_error("Failed to open intermediate file: " + im_file);
		}

		std::string line;
		while (std::getline(file, line)) {
			if (!line.empty() && line.back() == '\r') { // removing potential \r newlines
				line.pop_back();
			}
			if (line.empty()) {
				continue;
			}

			const size_t sep_pos = line.find('\t');
			if (sep_pos == std::string::npos) {
				throw std::runtime_error("Malformed intermediate file line: " + line);
			}

			std::string key = line.substr(0, sep_pos);
			std::string val = line.substr(sep_pos+1);
			grouped_values[std::move(key)].push_back(std::move(val));
		}
	}

	if (terminate.load(std::memory_order_acquire)) {
		return;
	}
	reducer->impl_->Init(task.id(), reduce_id, out_directory); // init later as only reduce calls need it
	for (const auto& [key, values] : grouped_values) {
		if (terminate.load(std::memory_order_acquire)) {
			return;
		}
		reducer->reduce(key, values);
	}

	if (!terminate.load(std::memory_order_acquire)) {
		reducer->impl_->Commit();
	}
}


/** Sleeps thread for some time between min_ms and max_ms.
 * Jitter should help reduce contention. */
static inline void random_sleep_ms(unsigned long min_ms, unsigned long max_ms) {
	thread_local std::mt19937_64 rng{std::random_device{}()};
  	std::uniform_int_distribution<unsigned long> dist(min_ms, max_ms);
  	std::this_thread::sleep_for(std::chrono::milliseconds(dist(rng)));
}
