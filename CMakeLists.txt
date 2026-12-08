cmake_minimum_required(VERSION 3.21)
project(omagdrive LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_AUTOMOC ON)
set(CMAKE_AUTORCC ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

if(NOT IS_ABSOLUTE "${CMAKE_INSTALL_PREFIX}")
  message(FATAL_ERROR "CMAKE_INSTALL_PREFIX must be an absolute path (got '${CMAKE_INSTALL_PREFIX}'). Reconfigure with an absolute prefix such as -DCMAKE_INSTALL_PREFIX=\"$HOME/.local\".")
endif()
include(GNUInstallDirs)
find_package(Qt6 REQUIRED COMPONENTS Core Gui Network Qml Quick QuickControls2 DBus Test)
find_program(GO_EXECUTABLE go REQUIRED)

# Use locally vendored Go dependencies when present (offline/sandbox builds),
# falling back to -mod=readonly in CI after `go mod download`.
if(EXISTS "${CMAKE_SOURCE_DIR}/daemon/vendor")
  set(OMAGDRIVE_GO_MOD_FLAG "-mod=vendor")
else()
  set(OMAGDRIVE_GO_MOD_FLAG "-mod=readonly")
endif()

# Everything but main.cpp, shared by the app and the tests, so each source
# compiles once and a new file in src/ needs no line here.
file(GLOB omagdrive_sources CONFIGURE_DEPENDS src/*.cpp src/*.h)
list(REMOVE_ITEM omagdrive_sources ${CMAKE_SOURCE_DIR}/src/main.cpp)
add_library(omagdrive_core STATIC ${omagdrive_sources})
target_include_directories(omagdrive_core PUBLIC src)
target_link_libraries(omagdrive_core PUBLIC
  Qt6::Core Qt6::Gui Qt6::Network Qt6::Qml Qt6::Quick Qt6::QuickControls2 Qt6::DBus)
target_compile_options(omagdrive_core PUBLIC -Wall -Wextra)

add_executable(omagdrive src/main.cpp src/resources.qrc)
target_link_libraries(omagdrive PRIVATE omagdrive_core)

# Go binaries built directly into ${CMAKE_BINARY_DIR}/ beside `omagdrive`.
add_custom_target(omagdrive-daemon ALL
  COMMAND "${GO_EXECUTABLE}" build "${OMAGDRIVE_GO_MOD_FLAG}" -o "${CMAKE_BINARY_DIR}/omagdrive-daemon" ./cmd/omagdrive-daemon
  WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}/daemon"
  COMMENT "Building omagdrive-daemon (${OMAGDRIVE_GO_MOD_FLAG})"
  VERBATIM
)

add_custom_target(omagdrive-ctl ALL
  COMMAND "${GO_EXECUTABLE}" build "${OMAGDRIVE_GO_MOD_FLAG}" -o "${CMAKE_BINARY_DIR}/omagdrive-ctl" ./cmd/omagdrive-ctl
  WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}/daemon"
  COMMENT "Building omagdrive-ctl (${OMAGDRIVE_GO_MOD_FLAG})"
  VERBATIM
)

# Configure the desktop launcher with the resolved installation bindir.
configure_file(
  "${CMAKE_SOURCE_DIR}/share/omagdrive.desktop.in"
  "${CMAKE_BINARY_DIR}/omagdrive.desktop"
  @ONLY
)

# The tests load the real Main.qml, so they carry the resources too.
enable_testing()
add_executable(omagdrive_tests tests/omagdrive_tests.cpp src/resources.qrc)
target_link_libraries(omagdrive_tests PRIVATE omagdrive_core Qt6::Test)
add_test(NAME omagdrive_tests COMMAND omagdrive_tests)
set_tests_properties(omagdrive_tests PROPERTIES
  ENVIRONMENT QT_QPA_PLATFORM=offscreen
  LABELS "gui"
)

add_test(NAME qmllint
  COMMAND "${CMAKE_SOURCE_DIR}/scripts/check-qmllint.sh"
)
set_tests_properties(qmllint PROPERTIES LABELS "gui")

add_test(NAME go_unit_tests
  COMMAND "${GO_EXECUTABLE}" test "${OMAGDRIVE_GO_MOD_FLAG}" -race -count=1 ./...
  WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}/daemon"
)
set_tests_properties(go_unit_tests PROPERTIES LABELS "unit")

add_test(NAME go_fuse_tests
  COMMAND "${GO_EXECUTABLE}" test "${OMAGDRIVE_GO_MOD_FLAG}" -tags=fuse -count=1 -timeout=60s -run TestFUSE ./...
  WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}/daemon"
)
set_tests_properties(go_fuse_tests PROPERTIES LABELS "fuse")

add_test(NAME go_drive_smoke_tests
  COMMAND "${GO_EXECUTABLE}" test "${OMAGDRIVE_GO_MOD_FLAG}" -tags=fuse,drive -count=1 -timeout=120s -run TestDrive ./cmd/omagdrive-daemon
  WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/daemon"
)
set_tests_properties(go_drive_smoke_tests PROPERTIES LABELS "drive")

# Configure with `-DCMAKE_INSTALL_PREFIX="$HOME/.local"` before building and
# installing (`cmake -B build -DCMAKE_INSTALL_PREFIX="$HOME/.local" && cmake --build build && cmake --install build`)
# so configured absolute paths in `.desktop` (and M4 Folio/systemd assets) stay
# consistent; a distro package configures with `-DCMAKE_INSTALL_PREFIX=/usr`.
get_filename_component(OMAGDRIVE_CONFIGURED_PREFIX "${CMAKE_INSTALL_PREFIX}" ABSOLUTE)
install(CODE "
  get_filename_component(_omagdrive_effective_prefix \"\${CMAKE_INSTALL_PREFIX}\" ABSOLUTE)
  if(NOT _omagdrive_effective_prefix STREQUAL \"${OMAGDRIVE_CONFIGURED_PREFIX}\")
    message(FATAL_ERROR
      \"CMAKE_INSTALL_PREFIX changed from configured '${OMAGDRIVE_CONFIGURED_PREFIX}' to '\${_omagdrive_effective_prefix}'. \"
      \"Reconfigure with -DCMAKE_INSTALL_PREFIX='\${_omagdrive_effective_prefix}' before building and installing so generated desktop paths match the install prefix.\"
    )
  endif()
")
install(TARGETS omagdrive RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}")
install(PROGRAMS
  "${CMAKE_BINARY_DIR}/omagdrive-daemon"
  "${CMAKE_BINARY_DIR}/omagdrive-ctl"
  DESTINATION "${CMAKE_INSTALL_BINDIR}"
)
install(FILES "${CMAKE_BINARY_DIR}/omagdrive.desktop" DESTINATION "${CMAKE_INSTALL_DATADIR}/applications")
install(FILES share/omagdrive.svg DESTINATION "${CMAKE_INSTALL_DATADIR}/icons/hicolor/scalable/apps")
install(FILES LICENSE DESTINATION "${CMAKE_INSTALL_DATADIR}/licenses/omagdrive")
