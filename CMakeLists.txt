cmake_minimum_required(VERSION 3.5)

set(TARGET_NAME schengen)

project(${TARGET_NAME})
include_directories(src/include)

set(ENABLE_FORMATS OFF CACHE BOOL "" FORCE)
set(ENABLE_GOOGLETEST OFF CACHE BOOL "" FORCE)
set(ENABLE_BENCHMARK OFF CACHE BOOL "" FORCE)

# DuckDB's top-level build can force an older C++ standard. Bump it while
# configuring vendored schengen because its Arrow dependency requires C++20.
set(_schengen_saved_cxx_standard "${CMAKE_CXX_STANDARD}")
set(CMAKE_CXX_STANDARD 20)
add_subdirectory(
  contrib/schengen
  ${CMAKE_CURRENT_BINARY_DIR}/vendor/schengen
  EXCLUDE_FROM_ALL
)
if (_schengen_saved_cxx_standard STREQUAL "")
  unset(CMAKE_CXX_STANDARD)
else ()
  set(CMAKE_CXX_STANDARD "${_schengen_saved_cxx_standard}")
endif ()

set(EXTENSION_SOURCES
  src/schengen_extension.cpp
)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} "" ${EXTENSION_SOURCES})

target_compile_features(${TARGET_NAME}_extension PRIVATE cxx_std_20)
target_compile_features(${TARGET_NAME}_loadable_extension PRIVATE cxx_std_20)

target_link_libraries(${TARGET_NAME}_extension schengen::core)
target_link_libraries(${TARGET_NAME}_loadable_extension schengen::core)
