// Keep the command's argument parsing, error boundary and scratch lifetime.
#define main geocoder_patch_command
#include "geocoder_patch.cpp"
#undef main

extern "C" int geocoder_patch_main(int argc, char** argv) {
    return geocoder_patch_command(argc, argv);
}
