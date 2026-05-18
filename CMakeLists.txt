cmake_minimum_required(VERSION 3.16)

project(hv VERSION 2.0.0 LANGUAGES CXX)

add_library(hv INTERFACE)
add_library(hv::hv ALIAS hv)

target_compile_features(hv INTERFACE cxx_std_20)
target_include_directories(
    hv
    INTERFACE
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
        $<INSTALL_INTERFACE:include>
)

if(WIN32)
    target_compile_definitions(hv INTERFACE WIN32_LEAN_AND_MEAN NOMINMAX _WIN32_WINNT=0x0601)
    target_link_libraries(hv INTERFACE ws2_32)
else()
    target_link_libraries(hv INTERFACE pthread)
endif()

option(BUILD_EXAMPLES "Build examples" OFF)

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
        target_link_libraries(hv_${example} PRIVATE hv::hv)
    endforeach()
endif()

include(GNUInstallDirs)

install(TARGETS hv EXPORT hvTargets)
install(DIRECTORY hv DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(FILES hv.h DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})

install(
    EXPORT hvTargets
    NAMESPACE hv::
    FILE hvTargets.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hv
)

include(CMakePackageConfigHelpers)
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/hvConfigVersion.cmake"
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)

configure_package_config_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/hvConfig.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/hvConfig.cmake"
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hv
)

install(
    FILES
        "${CMAKE_CURRENT_BINARY_DIR}/hvConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/hvConfigVersion.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hv
)
