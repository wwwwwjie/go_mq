package main

import (
	"flag"
	"log"

	"github.com/username/go_mq/internal/httpapi"
)

func main() {
	// 定义命令行参数
	port := flag.String("port", "8083", "HTTP server port")
	role := flag.String("role", "leader", "Server role (leader/follower)")

	// 解析命令行参数
	flag.Parse()

	// 启动 HTTP 服务
	addr := ":" + *port
	httpSrv := httpapi.NewServer(addr, *role)

	log.Printf("server [%s] listening on %s\n", *role, addr)
	log.Fatal(httpSrv.ListenAndServe())
}
