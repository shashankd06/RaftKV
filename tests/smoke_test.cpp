#include <gtest/gtest.h>

TEST(Build, UsesCpp17) {
    EXPECT_EQ(__cplusplus, 201703L);
}
