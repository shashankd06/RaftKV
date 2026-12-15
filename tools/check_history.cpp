#include "tools/linearizable.h"
#include <iostream>
#include <sstream>

// The proxy workload uses space-free ASCII tokens. Zero end time means UNKNOWN.
int main() {
    std::vector<raftkv::Operation> history;
    std::string line;
    while (std::getline(std::cin,line)) {
        std::istringstream row(line);
        raftkv::Operation op;
        std::uint64_t end;
        if (!(row >> op.invocation >> end >> op.reply)) return 2;
        if (end) op.response = end;
        std::string arg;
        while (row >> arg) op.args.push_back(arg);
        history.push_back(std::move(op));
    }
    if (history.empty() || !raftkv::linearizable(history)) return 1;
    std::cout << "linearizable attempts=" << history.size() << '\n';
}
