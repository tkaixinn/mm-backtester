#include <pybind11/pybind11.h>

int add(int a, int b) { return a + b; }

PYBIND11_MODULE(_core, m) {
    m.def("add", &add, "Add two ints (setup test)");
}