package main

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
)

// Mock database
var users = map[int]User{
	1: {UserID: 1, Name: "john", Email: "joh@do.com", Role: "admin"},
	4: {UserID: 4, Name: "emmy", Email: "emmy@gmail.com", Role: "user"},
	7: {UserID: 7, Name: "michael", Email: "michael@gmail.com", Role: "user"},
	10: {UserID: 10, Name: "sarah", Email: "sarah@gmail.com", Role: "user"},

}

func main() {
	r := gin.Default()

	// GET /users/:userid
	r.GET("/users/:userid", func(c *gin.Context) {
		idStr := c.Param("userid")
		id, err := strconv.Atoi(idStr)

		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid User ID"})
			return
		}

		user, exists := users[id]
		if !exists {
			c.JSON(http.StatusNotFound, gin.H{"message": "user not found"})
			return
		}

		c.JSON(http.StatusOK, user)
	})

	// Start service on port 8081
	r.Run(":8081") 
}