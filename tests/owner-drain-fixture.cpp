// Windows model-free fixture built against the same HTTP and owner-control code as the CLI.
#include "../examples/server/httplib.h"
#include "../examples/cli/crispasr_owner_drain.h"
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <memory>

int main() {
    httplib::Server server;
    CrispasrOwnerDrain owner;
    if (!owner.configure(std::getenv("CRISPASR_CONTROL_GENERATION")))
        return 2;
    std::atomic<bool> produced{false};
    server.set_pre_routing_handler([&](const httplib::Request&, httplib::Response& response) {
        if (!owner.draining())
            return httplib::Server::HandlerResponse::Unhandled;
        response.status = 503;
        return httplib::Server::HandlerResponse::Handled;
    });
    server.Get("/health", [](const auto&, auto& response) { response.set_content("ok", "text/plain"); });
    std::atomic<bool> stream_finished{false};
    server.Get("/stream-status", [&](const auto&, auto& response) {
        response.set_content(stream_finished.load() ? "joined" : "working", "text/plain");
    });
    server.Get("/stream", [&](const auto&, auto& response) {
        auto cancelled = std::make_shared<std::atomic<bool>>(false);
        auto producer = std::make_shared<CrispasrResponseProducer>([cancelled] { *cancelled = true; });
        producer->worker = std::thread([cancelled, &stream_finished] {
            while (!cancelled->load())
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            stream_finished = true;
        });
        response.set_chunked_content_provider("text/plain", [](size_t offset, httplib::DataSink& sink) {
            if (offset >= 65536) {
                sink.done();
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            return sink.write("0123456789abcdef", 16);
        }, [producer](bool) {});
    });
    server.Get("/accepted", [&](const auto&, auto& response) {
        std::atomic<bool> cancelled{false};
        {
            CrispasrResponseProducer producer([&] { cancelled = true; });
            producer.worker = std::thread([&] {
                while (!cancelled.load())
                    std::this_thread::sleep_for(std::chrono::milliseconds(2));
                std::this_thread::sleep_for(std::chrono::milliseconds(30));
                produced = true;
            });
            std::cout << "accepted" << std::endl;
            for (int i = 0; i < 300 && !owner.draining(); ++i)
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        response.set_content("finished", "text/plain");
    });
    int port = server.bind_to_any_port("127.0.0.1");
    if (port <= 0)
        return 3;
    owner.watch(server);
    std::atomic<bool> finished{false};
    std::thread deadline([&] {
        auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!finished && std::chrono::steady_clock::now() < end)
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        if (!finished)
            server.stop();
    });
    std::cout << port << std::endl;
    server.listen_after_bind();
    finished = true;
    deadline.join();
    return owner.draining() && produced ? 0 : 4;
}
