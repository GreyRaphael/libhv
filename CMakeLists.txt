cmake_minimum_required(VERSION 3.20)
project(hv VERSION 2.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
add_compile_options("$<$<CXX_COMPILER_ID:MSVC>:/utf-8>")
add_library(hv INTERFACE)
target_include_directories(hv INTERFACE $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>)

if(WIN32)
    target_compile_definitions(hv INTERFACE WIN32_LEAN_AND_MEAN NOMINMAX _WIN32_WINNT=0x0A00)
    target_link_libraries(hv INTERFACE ws2_32)
else()
    target_link_libraries(hv INTERFACE pthread)
endif()

# examples
option(BUILD_EXAMPLES "Build examples" ON)
if(BUILD_EXAMPLES)
    set(HV_EXAMPLES
        tcp_server
        tcp_client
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
