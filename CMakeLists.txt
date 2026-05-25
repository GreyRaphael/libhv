cmake_minimum_required(VERSION 3.20)
project(hv VERSION 2.0.0 LANGUAGES CXX)

add_compile_options("$<$<CXX_COMPILER_ID:MSVC>:/utf-8>")
add_library(hv INTERFACE)
target_compile_features(hv INTERFACE cxx_std_20)
target_include_directories(hv INTERFACE $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>)

if(WIN32)
    target_compile_definitions(hv INTERFACE WIN32_LEAN_AND_MEAN NOMINMAX _WIN32_WINNT=0x0A00)
    target_link_libraries(hv INTERFACE ws2_32)
else()
    find_package(Threads REQUIRED)
    target_link_libraries(hv INTERFACE Threads::Threads)
endif()

option(HV_USE_IO_URING "Use io_uring on Linux (requires liburing)" OFF)
if(HV_USE_IO_URING)
    if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
        message(FATAL_ERROR "HV_USE_IO_URING is only supported on Linux")
    endif()

    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND OR PKG_CONFIG_FOUND)
        pkg_check_modules(LIBURING QUIET liburing)
    endif()

    if(LIBURING_FOUND)
        target_compile_definitions(hv INTERFACE HV_USE_IO_URING)
        target_include_directories(hv INTERFACE ${LIBURING_INCLUDE_DIRS})
        target_compile_options(hv INTERFACE ${LIBURING_CFLAGS_OTHER})
        target_link_libraries(hv INTERFACE ${LIBURING_LIBRARIES})
        target_link_options(hv INTERFACE ${LIBURING_LDFLAGS_OTHER})
        if(LIBURING_LIBRARY_DIRS)
            target_link_directories(hv INTERFACE ${LIBURING_LIBRARY_DIRS})
        endif()
    else()
        find_path(LIBURING_INCLUDE_DIR liburing.h)
        find_library(LIBURING_LIBRARY uring)
        if(NOT LIBURING_INCLUDE_DIR OR NOT LIBURING_LIBRARY)
            message(FATAL_ERROR "HV_USE_IO_URING requires liburing headers and library")
        endif()
        target_compile_definitions(hv INTERFACE HV_USE_IO_URING)
        target_include_directories(hv INTERFACE ${LIBURING_INCLUDE_DIR})
        target_link_libraries(hv INTERFACE ${LIBURING_LIBRARY})
    endif()
endif()

# examples
option(BUILD_EXAMPLES "Build examples" ON)
if(BUILD_EXAMPLES)
    set(HV_EXAMPLES
        tcp_server
        tcp_client
        tcp_one_acceptor_multi_workers
        tcp_multi_acceptors
        tcp_reuseport
        unpack_delimiter
        unpack_fixed_length
        unpack_length_field
        udp_server
        udp_client
        http_server
        http_client
        websocket_server
        websocket_client
        mqtt_server
        mqtt_client
        tcp_uds
    )

    foreach(example IN LISTS HV_EXAMPLES)
        add_executable(hv_${example} examples/${example}.cpp)
        target_link_libraries(hv_${example} PRIVATE hv)
    endforeach()
endif()
