#pragma once
#include "requestor.hpp"
#include "rpc_caller.hpp"
#include "rpc_register_discover.hpp"
#include "../common/dispatcher.hpp"
namespace tewrpc
{
    namespace client
    {
        // 上层主要有三个客户端，一个是服务注册客户端，服务发现客户端，rpc调用客户端
        // 只要RegisterClient实例化对象，就代表这个对象已经连接好注册中心，并且回调函数都已经设置好,向外提供一个服务注册接口
        class RegisterClient
        {
        public:
            using ptr = std::shared_ptr<RegisterClient>;
            // 构造函数中传递的参数是用来连接注册中心服务器的地址
            RegisterClient(const std::string &ip, const uint32_t &port)
                : _requestor(std::make_shared<Requestor>()),
                  _dispatcher(std::make_shared<Dispatcher>()),
                  _register(std::make_shared<Register>(_requestor))
            {
                // 将对应的回调函数都设置好
                // 因为服务注册客户端，它只会发送服务注册请求，然后接收对应的响应，不会收到其他的消息，所以只需要requestor模块的OnResponse针对响应进行处理即可
                auto rsp_callback = std::bind(&Requestor::OnResponse, _requestor.get(), std::placeholders::_1, std::placeholders::_2);
                // 首先将requestor模块的针对响应的接口注册给dispatcher模块
                _dispatcher->Register<tewrpc::BaseMessage>(tewrpc::MTYPE::RSP_SERVICE, rsp_callback);
                // 然后再将dispatcher模块中针对消息分发的接口设置给连接客户端对象里
                _register_client = ClientFactory::Create(ip, port); // 连接注册中心
                _register_client->SetOnMessageCallback(std::bind(&tewrpc::Dispatcher::Onmessage, _dispatcher.get(), std::placeholders::_1, std::placeholders::_2));
                _register_client->connect();
                // 接下来就可以进行通信，也就是想注册中心发送服务注册请求了
            }
            // 向外提供服务发现功能
            bool RegisterMethod(const std::string &method, const Json::Value &host)
            {
                return _register->RegisterMethod(_register_client->connection(), method, host);
            }

        private:
            Requestor::ptr _requestor;        // 发送请求需要使用Requetsor对象
            Dispatcher::ptr _dispatcher;      // 用来消息分发的对象
            Register::ptr _register;          // 提供服务注册功能的对象
            BaseClient::ptr _register_client; // 用来连接注册中心的对象
        };
        // 当实例化了DiscoverClient对象后，就表明该对象已经连接到注册中心，可以发送服务发现请求了
        class DiscoverClient
        {
        public:
            using ReleaseClientCallback=std::function<void(const Json::Value&)>;
            using ptr = std::shared_ptr<DiscoverClient>;
            // 构造函数传递的是用来连接注册中心的服务器地址
            DiscoverClient(const std::string &ip, const uint32_t &port,const ReleaseClientCallback&cb)
                : _requestor(std::make_shared<Requestor>()),
                  _dispatcher(std::make_shared<Dispatcher>()),
                  _discover(std::make_shared<Discover>(_requestor,cb))
            {
                // 发现客户端它不仅能够接收到服务发现请求的响应，它还会接收到注册中心发送来的，上线请求和下线请求，需要设置独立设置给dispatcher进行处理
                // 针对普通的响应进行处理
                auto rsp_callback = std::bind(&Requestor::OnResponse, _requestor.get(), std::placeholders::_1, std::placeholders::_2);
                // 首先将requestor模块的针对响应的接口注册给dispatcher模块
                _dispatcher->Register<BaseMessage>(MTYPE::RSP_SERVICE, rsp_callback);
                // 针对上线下线请求进行处理
                auto req_on_off_cb = std::bind(&Discover::OnOffRequestHandle, _discover.get(), std::placeholders::_1, std::placeholders::_2);
                _dispatcher->Register<ServiceRequest>(MTYPE::REQ_SERVICE, req_on_off_cb);
                // 连接注册中心,建立连接
                _discover_client = ClientFactory::Create(ip, port); // 连接注册中心
                _discover_client->SetOnMessageCallback(std::bind(&tewrpc::Dispatcher::Onmessage, _dispatcher.get(), std::placeholders::_1, std::placeholders::_2));
                _discover_client->connect();
            }
            // 向外提供服务发现的功能
            bool DiscoverHosts(const std::string &method, Json::Value &host)
            {
                return _discover->DiscoverHosts(_discover_client->connection(), method, host);
            }

        private:
            Requestor::ptr _requestor;        // 发送请求需要使用Requetsor对象
            Dispatcher::ptr _dispatcher;      // 用来消息分发的对象
            Discover::ptr _discover;          // 提供服务发现功能的对象
            BaseClient::ptr _discover_client; // 用来连接注册中心服务器的muduo客户端对象
        };

        class RpcClient
        {
        public:
            using ptr = std::shared_ptr<RpcClient>;
            // 由这个enablediscover来决定后面的地址是注册中心的地址还是服务提供者的地址
            // 如果启用了服务发现，则后面的地址就是注册中心地址，如果没有启用，那么就是服务提供者的地址
            RpcClient(bool enablediscover, const std::string &ip, const uint32_t &port)
                : _enablediscover(enablediscover),
                  _requestor(std::make_shared<Requestor>()),
                  _caller(std::make_shared<RpcCaller>(_requestor)),
                  _dispatcher(std::make_shared<Dispatcher>())
            {
                // rpc客户端它只接收针对rpc请求的响应，其他没有
                // 针对普通的响应进行处理
                auto rsp_callback = std::bind(&Requestor::OnResponse, _requestor.get(), std::placeholders::_1, std::placeholders::_2);
                // 首先将requestor模块的针对响应的接口注册给dispatcher模块
                _dispatcher->Register<BaseMessage>(MTYPE::RSP_RPC, rsp_callback);
                // 然后根据是否启用了服务发现功能，来决定是否实例化discoverclient对象
                if (_enablediscover)
                {
                    // 一旦这个对象实例化了，就会连接注册中心，并且对应的回调函数也设置好了
                    //还需要将从客户端池中移除对应地址的客户端接口设置给discoverclient
                    auto release_cb=std::bind(&RpcClient::RemoveClient,this,std::placeholders::_1);
                    _discoverclient = std::make_shared<DiscoverClient>(ip, port,release_cb);
                }
                // 没有启用服务发现，那么就是连接固定的服务器(服务提供者)
                _rpc_client = ClientFactory::Create(ip, port);
                _rpc_client->SetOnMessageCallback(std::bind(&tewrpc::Dispatcher::Onmessage, _dispatcher.get(), std::placeholders::_1, std::placeholders::_2));
                _rpc_client->connect();
            }
            // rpc客户端，就是向外提供rpc调用接口
            bool Call(const std::string method_name, const Json::Value &params, Json::Value &result)
            {
                //获取一个已经连接上服务器(要么是根据服务发现获取到的主机地址，要么是指定的服务器地址)的客户端对象
                BaseClient::ptr client=GetClient(method_name);
                if(client.get()==nullptr)
                {
                    ErrLog("获取的客户端对象不存在");
                    return false;
                }
                return _caller->call(client->connection(),method_name,params,result);
            }
            bool Call(const std::string &method_name, const Json::Value &params, std::future<Json::Value> &res_future)
            {
                BaseClient::ptr client=GetClient(method_name);
                if(client.get()==nullptr)
                {
                    ErrLog("获取的客户端对象不存在");
                    return false;
                }
                return _caller->call(client->connection(),method_name,params,res_future);
            }
            bool Call(const std::string &method_name, const Json::Value &params, const RpcCaller::JsonResultCallback &res_callback)
            {
                BaseClient::ptr client=GetClient(method_name);
                if(client.get()==nullptr)
                {
                    ErrLog("获取的客户端对象不存在");
                    return false;
                }
                return _caller->call(client->connection(),method_name,params,res_callback);
            }

        private:
            // 【有疑问，这里仿函数具体如何作用的！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！！】
            // unordered_map是需要通过key值来计算哈希值的，但是现在我们的key是一个关键字，不能计算，所以需要自己写一个仿函数。
            // 这里使用了一个仿函数，设置给hash表进行计算
            struct JsonHsotHash
            {
                size_t operator()(const Json::Value &host) const
                {
                    std::string addr = host[KEY_SERVICE_IP].asString() + std::to_string(host[KEY_SERVICE_PORT].asInt());
                    return std::hash<std::string>{}(addr);
                }
            };
            // 封装获取客户端对象(启用和没有启用)
            BaseClient::ptr GetClient(const std::string &method)
            {
                // 下面操作就是用来获取(已经根据地址建立好连接，设置好回调函数)的客户端对象，启用服务发现，就到客户端池中获取(没有就新建)
                // 否则就用一开始连接指定服务器的客户端
                BaseClient::ptr client;
                // 首先要判断是否启用了服务发现
                if (_enablediscover)
                {
                    // 启用了服务发现，那么在调用rpc之前，先根据名称进行服务发现，获取可以提供的主机地址
                    Json::Value host;
                    
                    bool ret = _discoverclient->DiscoverHosts(method, host);
                    if (ret == false)
                    {
                        ErrLog("当前%s服务，没有找到服务提供者",host[KEY_SERVICE_IP].asCString());
                        return BaseClient::ptr();
                    }
                    // 发现成功，则利用发现的主机，去客户端池中查看，是否已经有对应的客户端
                    client = GetClientFromPool(host);
                    if (client.get() == nullptr)
                    {
                        // 说明客户端池中没有该客户端，就需要创建客户端然后插入到池中去,要注意创建完客户端还需要将dispatcher回调函数设置给客户端，然后发起连接
                        client = MakeClient(host);
                    }
                    // 否则客户端池中有对应的客户端对象，就直接用即可
                }
                else
                {
                    // 没有启用服务发现，则直接使用固定的rpc_client来进行rpc调用
                    client = _rpc_client;
                }
                return client;
            }
            // 下面实现针对这个客户端池做出的一些增删查改操作,因为需要加锁，所以封装实现
            // 1.从客户端池中获取地址对应的客户端
            BaseClient::ptr GetClientFromPool(const Json::Value &host)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _rpc_client_pools.find(host);
                if (it == _rpc_client_pools.end())
                {
                    return BaseClient::ptr();
                }
                return it->second;
            }
            // 2.创建一个客户端，插入到客户端池中(要注意客户端创建完毕后需要设置回调函数并且向服务器发起链接)
            BaseClient::ptr MakeClient(const Json::Value &host)
            {
                
                BaseClient::ptr client;
                client = ClientFactory::Create(host[KEY_SERVICE_IP].asString(), host[KEY_SERVICE_PORT].asInt());
                client->SetOnMessageCallback(std::bind(&tewrpc::Dispatcher::Onmessage, _dispatcher.get(), std::placeholders::_1, std::placeholders::_2));
                client->connect();
                PutClient(host,client);
                return client;
            }

            // 3.从客户端池中移除指定地址的客户端
            void RemoveClient(const Json::Value &host)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _rpc_client_pools.find(host);
                if (it == _rpc_client_pools.end())
                {
                    // 说明客户端池中就没有该客户端
                    return;
                }
                _rpc_client_pools.erase(it);
            }
            //4.将主机地址与对应的客户端对象插入到客户端池中
            void PutClient(const Json::Value&host,const BaseClient::ptr&client)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _rpc_client_pools.insert(std::make_pair(host,client));
            }
        private:
            std::mutex _mutex;
            bool _enablediscover;                                                             // 表示是否启用服务发现功能，如果不启用就直接连接指定服务提供者服务器
            Requestor::ptr _requestor;                                                        // 发送请求需要使用Requetsor对象
            RpcCaller::ptr _caller;                                                           // 提供rpc发送接口的对象
            Dispatcher::ptr _dispatcher;                                                      // 用来消息分发的对象
            DiscoverClient::ptr _discoverclient;                                              // 提供服务发现功能的客户端对象
            BaseClient::ptr _rpc_client;                                                      // 这个客户端是当不启用服务发现时，固定的连接着服务提供者服务器的客户端对象
            std::unordered_map<Json::Value, BaseClient::ptr, JsonHsotHash> _rpc_client_pools; // 这个是启用了服务发现后，用来存储所有的rpc客户端
            // 也就是调用完rpc服务后对应的rpc客户端不会释放，而是会存储在这个客户端池中，当下次调用对应的服务时，可以直接通过池中对象来进行调用
            // 而不需要重新创建rpc客户端进行连接建立，只有当对应服务提供者下线了，这边的客户端才要释放掉。
            // 也就是客户端池中的对象都是一直连接着对应的服务器的。当服务发现返回的服务提供者地址与客户端连接的地址一致，就可以获取出来，然后直接调用服务
        };
    }
}