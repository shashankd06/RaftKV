#include "tools/linearizable.h"
#include <gtest/gtest.h>

namespace raftkv {
TEST(Checker, SequentialAndOverlapping) {
    EXPECT_TRUE(linearizable({{{"SET","a","1"},1,5,"+OK"},
                             {{"GET","a"},2,4,"_"}, {{"GET","a"},6,7,"$1"},
                             {{"GET","b"},1,8,"_"}, {{"DEL","a"},9,10,":1"}}));
    EXPECT_TRUE(linearizable({{{"INCR","a"},1,4,":2"},{{"INCR","a"},2,3,":1"}}));
}

TEST(Checker, StaleLostPhantomAndDoubleApply) {
    EXPECT_FALSE(linearizable({{{"SET","a","1"},1,2,"+OK"},{{"SET","a","2"},3,4,"+OK"},
                              {{"GET","a"},5,6,"$1"}}));
    EXPECT_FALSE(linearizable({{{"SET","a","1"},1,2,"+OK"},{{"GET","a"},3,4,"_"}}));
    EXPECT_FALSE(linearizable({{{"GET","a"},1,2,"$phantom"}}));
    EXPECT_FALSE(linearizable({{{"INCR","a"},1,2,":1"},{{"GET","a"},3,4,"$2"}}));
}

TEST(Checker, UnknownMayApplyOrDisappear) {
    Operation unknown{{"SET","k","x"},2,std::nullopt,{}};
    EXPECT_TRUE(linearizable({unknown, {{"GET","k"},3,4,"$x"}}));
    EXPECT_TRUE(linearizable({unknown, {{"GET","k"},3,4,"_"}}));
    EXPECT_TRUE(linearizable({unknown, {{"GET","k"},3,4,"_"}, {{"GET","k"},5,6,"$x"}}));
    EXPECT_FALSE(linearizable({unknown, {{"GET","k"},3,4,"$x"}, {{"GET","k"},5,6,"_"}}));
    EXPECT_FALSE(linearizable({unknown, {{"GET","k"},0,1,"$x"}}));
}

TEST(Checker, RetryIdentity) {
    Args req{"RAFTKV.REQ","alice","42","INCR","a"};
    EXPECT_TRUE(linearizable({{req,1,{},{}},{{"GET","a"},2,3,"$1"},{req,4,5,":1"}}));
    EXPECT_FALSE(linearizable({{req,1,{},{}},{req,4,5,":2"}}));
    EXPECT_FALSE(linearizable({{req,1,2,":1"},{req,3,4,":1"},{{"GET","a"},5,6,"$2"}}));
    EXPECT_TRUE(linearizable({{{"INCR","a"},1,{},{}},{{"INCR","a"},3,4,":2"}}));
}
} // namespace raftkv
