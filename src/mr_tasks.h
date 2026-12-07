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
	BaseMapperInternal(unsigned int map_id, unsigned int n_reducers, std::string intermediate_directory) : 
		map_id_(map_id), n_reducers_(n_reducers), im_dir_(intermediate_directory) {
		if (n_reducers <= 0) {
			throw std::invalid_argument("BaseMapperInternal must have at least one reducer.");
		}
		for (size_t i = 0; i < n_reducers_; i++) {
			const std::string path = (std::filesystem::path(im_dir_) / ("m" + std::to_string(map_id_) + "_r" + std::to_string(i))).string();
			im_streams_.emplace_back(path, std::ios::out | std::ios::trunc);
		}
	}

	void flush() {
		for (auto& stream : im_streams_) {
			stream.flush();
		}
	}

	unsigned int map_id_;
	unsigned int n_reducers_;
	std::string im_dir_;
	std::vector<std::ofstream> im_streams_; // intermediate_streams
};


/* CS6210_TASK Implement this function */
inline BaseMapperInternal::BaseMapperInternal() {
	throw std::invalid_argument("Error: BaseMapperInternal must be initialized with arguments.");
}


/* CS6210_TASK Implement this function */
inline void BaseMapperInternal::emit(const std::string& key, const std::string& val) {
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
};


/* CS6210_TASK Implement this function */
inline BaseReducerInternal::BaseReducerInternal() {

}


/* CS6210_TASK Implement this function */
inline void BaseReducerInternal::emit(const std::string& key, const std::string& val) {
	std::cout << "Dummy emit by BaseReducerInternal: " << key << ", " << val << std::endl;
}
