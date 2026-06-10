package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

// --- Configuration ---
const (
	BrokerAddress = "localhost:9092" // Redpanda/Kafka broker
	TopicName     = "submissions_queue"
	MaxFileSize   = 5 << 20 // 5 MB max upload
)

// --- Structs ---
type SubmissionMetadata struct {
	SubmissionID string `json:"submission_id"`
	TeamID       string `json:"team_id"`
	Language     string `json:"language"`
	Timestamp    int64  `json:"timestamp"`
}

// Global Kafka Writer (Thread-safe)
var kafkaWriter *kafka.Writer

func init() {
	// Initialize the Kafka/Redpanda writer
	kafkaWriter = &kafka.Writer{
		Addr:         kafka.TCP(BrokerAddress),
		Topic:        TopicName,
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond, // Low latency batching
	}
}

// Middleware: Authentication
func AuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		apiKey := c.GetHeader("X-API-Key")
		
		// In production, validate this against a fast cache like Redis or a DB
		if apiKey == "" || len(apiKey) < 16 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Missing or invalid X-API-Key"})
			c.Abort()
			return
		}

		// Mock extraction of TeamID from API Key
		teamID := "team_" + apiKey[:6] 
		c.Set("team_id", teamID)
		c.Next()
	}
}

// Handler: Submission Processing
func HandleSubmission(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, MaxFileSize)

	file, header, err := c.Request.FormFile("source_code")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid file upload or file exceeds 5MB limit"})
		return
	}
	defer file.Close()

	language := c.PostForm("language")
	if !isValidLanguage(language) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Unsupported language. Use cpp, rust, or go"})
		return
	}

	ext := strings.ToLower(filepath.Ext(header.Filename))
	if !isValidExtension(language, ext) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "File extension does not match requested language"})
		return
	}

	teamID := c.GetString("team_id")
	submissionID := fmt.Sprintf("sub_%d", time.Now().UnixNano())
	
	// err = c.SaveUploadedFile(header, fmt.Sprintf("/tmp/uploads/%s%s", submissionID, ext))

	metadata := SubmissionMetadata{
		SubmissionID: submissionID,
		TeamID:       teamID,
		Language:     language,
		Timestamp:    time.Now().Unix(),
	}

	metadataBytes, _ := json.Marshal(metadata)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err = kafkaWriter.WriteMessages(ctx,
		kafka.Message{
			Key:   []byte(teamID), // Partition by team ID to maintain ordering if needed
			Value: metadataBytes,
		},
	)

	if err != nil {
		log.Printf("Failed to write to queue: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to queue submission. Please try again."})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{
		"message":       "Submission queued successfully",
		"submission_id": submissionID,
		"status":        "pending",
	})
}

// Helper Functions
func isValidLanguage(lang string) bool {
	valid := map[string]bool{"cpp": true, "rust": true, "go": true}
	return valid[lang]
}

func isValidExtension(lang, ext string) bool {
	validExts := map[string]string{
		"cpp":  ".cpp",
		"rust": ".rs",
		"go":   ".go",
	}
	return validExts[lang] == ext
}

func main() {
	gin.SetMode(gin.ReleaseMode)
	r := gin.Default()

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "alive"})
	})

	api := r.Group("/api/v1")
	api.Use(AuthMiddleware())
	{
		api.POST("/submit", HandleSubmission)
	}

	fmt.Println("API Gateway starting on :8080...")
	if err := r.Run(":8080"); err != nil {
		log.Fatalf("Server failed to start: %v", err)
	}
}