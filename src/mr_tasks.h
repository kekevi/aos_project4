#pragma once

#include <string>
#include <iostream>
#include <fstream>
#include <stdexcept>
#include <filesystem>
#include <functional>

/*
Outline/Notes:
- emit() is called by the user's map and reduce functions
- worker needs to create the baseXinternal so these classes can take in parameters
- intermediate file format is `im_dir/m{map_id}_r{reduce_id}`
*/

/* CS6210_TASK Implement this data structureas per your implementation.
		You will need this when your worker is running the map task*/
struct BaseMapperInternal {

	/* DON'T change this function's signature */
	BaseMapperInternal();

	/* DON'T change this function's signature */
	void emit(const std::string& key, const std::string& val);

	/* NOW you can add below, data members and member functions as per the need of your implementation*/
	void Init(int64_t id, unsigned int map_id, unsigned int n_reducers, std::string intermediate_directory) {
		if (n_reducers <= 0) {
			throw std::invalid_argument("BaseMapperInternal must have at least one reducer.");
		}
		id_ = id; map_id_ = map_id; n_reducers_ = n_reducers; im_dir_ = intermediate_directory;
		im_streams_.clear();

		// im_dir_ should be made existant by master
		for (size_t i = 0; i < n_reducers_; i++) {
			const std::string path = im_path(i) + ".t" + std::to_string(id_);
			im_streams_.emplace_back(path, std::ios::out | std::ios::trunc);
		}
	}

	/* Call on success to finalize the task's results. */
	void Commit() {
		for (auto& stream : im_streams_) {
			stream.flush();
			if (!stream) throw std::runtime_error("Write error on intermediate file");
			stream.close();
		}
		for (size_t i = 0; i < n_reducers_; i++) {
			std::filesystem::rename(im_path(i) + ".t" + std::to_string(id_), im_path(i));
		}
	}

	std::string im_path(size_t reducer) const {
		return (std::filesystem::path(im_dir_) / ("m" + std::to_string(map_id_) + "_r" + std::to_string(reducer))).string();
	}

	int64_t id_; // to namespace temp files
	unsigned int map_id_;
	unsigned int n_reducers_;
	std::string im_dir_;
	std::vector<std::ofstream> im_streams_; // intermediate_streams
};


/* CS6210_TASK Implement this function */
inline BaseMapperInternal::BaseMapperInternal() : map_id_(0), n_reducers_(0), im_dir_("") {}


/* CS6210_TASK Implement this function */
inline void BaseMapperInternal::emit(const std::string& key, const std::string& val) {
	if (im_streams_.empty()) {
		throw std::logic_error("BaseMapperInternal used before initialization.");
	}
	const size_t bucket = std::hash<std::string>{}(key) % im_streams_.size();
	auto& stream = im_streams_[bucket];
	stream << key << '\t' << val << '\n';
}


/*-----------------------------------------------------------------------------------------------*/


/* CS6210_TASK Implement this data structureas per your implementation.
		You will need this when your worker is running the reduce task*/
struct BaseReducerInternal {

		/* DON'T change this function's signature */
		BaseReducerInternal();

		/* DON'T change this function's signature */
		void emit(const std::string& key, const std::string& val);

		/* NOW you can add below, data members and member functions as per the need of your implementation*/
		void Init(int64_t id, unsigned int reduce_id, std::string out_directory) {
			id_ = id; reduce_id_ = reduce_id; out_directory_ = out_directory;
			if (out_stream_.is_open()) {
				out_stream_.close();
			}
			out_stream_.clear();

			// out_directory should be made existant by master
			const std::string path = out_path() + ".t" + std::to_string(id_);
			out_stream_.open(path, std::ios::out | std::ios::trunc);
			if (!out_stream_) {
				throw std::runtime_error("Failed to open " + path);
			}
		}

		/* Call on success to finalize the task's results. */
		void Commit() {
			out_stream_.flush();
			std::filesystem::rename(out_path() + ".t" + std::to_string(id_), out_path());
		}

		std::string out_path() const {
			return (std::filesystem::path(out_directory_) / ("out_" + std::to_string(reduce_id_))).string();
		}

		int64_t id_;
		unsigned int reduce_id_;
		std::string out_directory_;
		std::ofstream out_stream_;

};


/* CS6210_TASK Implement this function */
inline BaseReducerInternal::BaseReducerInternal() {

}


/* CS6210_TASK Implement this function */
inline void BaseReducerInternal::emit(const std::string& key, const std::string& val) {
	if (!out_stream_.is_open()) {
		throw std::runtime_error("Output stream is not open in BaseReducerInternal::emit");
	}
	out_stream_ << key << " " << val << '\n';
}
