package main

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

type Config struct {
	messageCount int
	addresses    []string
	index        int
}

func loadConfig(configFile string, index string) *Config {
	cfg := &Config{
		messageCount: 0,
		addresses:    []string{},
		index:        0,
	}

	fmt.Sscanf(index, "%d", &cfg.index)

	file, err := os.Open(configFile)
	if err != nil {
		log.Fatal("Failed to open config file:", err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)

	scanner.Scan()
	_, err = fmt.Sscanf(scanner.Text(), "%d", &cfg.messageCount)
	if err != nil {
		log.Fatal("Failed to read config file:", err)
	}

	for scanner.Scan() {
		cfg.addresses = append(cfg.addresses, strings.Replace(scanner.Text(), " ", ":", 1))
	}

	return cfg
}

func listen(config *Config, conn *net.UDPConn, wg *sync.WaitGroup) {
	buffer := make([]byte, 1024)

	for i := 0; i < config.messageCount*len(config.addresses); i++ {
		n, clientAddr, err := conn.ReadFromUDP(buffer)
		if err != nil {
			log.Printf("Read error: %v", err)
			continue
		}

		if n != 1024 {
			log.Printf("Received message of incorrect length from %s: expected 1024 bytes, got %d bytes", clientAddr, n)
			continue
		}

		checksum := sha1.Sum(buffer[0:1004])
		rez := ""
		if !bytes.Equal(checksum[:], buffer[1004:]) {
			rez = "FAIL"
		} else {
			rez = "OK"
		}
		fmt.Printf("%s %d %x %x\n", rez, buffer[0], checksum, buffer[1004:1024])
		fmt.Printf("%d\n", i)
	}
	wg.Done()
}

func broadcast(config *Config, conn *net.UDPConn, message []byte, wg *sync.WaitGroup) {
	for index := range config.addresses {
		remoteAddr, err := net.ResolveUDPAddr("udp", config.addresses[index])
		if err != nil {
			log.Printf("Failed to resolve address %s: %v", config.addresses[index], err)
			return
		}
		_, err = conn.WriteToUDP(message, remoteAddr)
		if err != nil {
			log.Printf("Failed to send message to %s: %v", config.addresses[index], err)
			return
		}
	}
	wg.Done()
}

func main() {
	if len(os.Args) < 3 {
		log.Fatal("Usage: main <config_file> <index>")
	}

	config := loadConfig(os.Args[1], os.Args[2])

	addr, err := net.ResolveUDPAddr("udp", config.addresses[config.index])
	if err != nil {
		log.Fatal(err)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		log.Fatal("Listen failed:", err)
	}
	defer conn.Close()

	wg_listen := new(sync.WaitGroup)
	wg_broadcast := new(sync.WaitGroup)

	wg_listen.Add(1)
	go listen(config, conn, wg_listen)

	time.Sleep(15 * time.Second)

	message := make([]byte, 1024)
	message[0] = byte(config.index)
	for i := 1; i < 1004; i++ {
		message[i] = byte(rand.Intn(256))
	}
	checksum := sha1.Sum(message[0:1004])
	copy(message[1004:], checksum[:])

	wg_broadcast.Add(config.messageCount)
	for i := 0; i < config.messageCount; i++ {
		go broadcast(config, conn, message, wg_broadcast)
	}

	wg_listen.Wait()
	wg_broadcast.Wait()
}
