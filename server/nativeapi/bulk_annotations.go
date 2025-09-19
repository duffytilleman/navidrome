package nativeapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/navidrome/navidrome/log"
	"github.com/navidrome/navidrome/model"
	"github.com/navidrome/navidrome/model/request"
	"github.com/navidrome/navidrome/server/events"
)

// BulkAnnotationUpdate represents a single annotation update request
type BulkAnnotationUpdate struct {
	ItemID    string     `json:"itemId"`
	ItemType  string     `json:"itemType"`  // "song", "album", or "artist"
	PlayCount *int       `json:"playCount,omitempty"`
	PlayDate  *time.Time `json:"playDate,omitempty"`
	Rating    *int       `json:"rating,omitempty"`
	Starred   *bool      `json:"starred,omitempty"`
}

// BulkAnnotationRequest represents the request payload for bulk annotation updates
type BulkAnnotationRequest struct {
	Updates []BulkAnnotationUpdate `json:"updates"`
}

// BulkAnnotationResponse represents the response from bulk annotation updates
type BulkAnnotationResponse struct {
	Success int      `json:"success"`
	Failed  int      `json:"failed"`
	Errors  []string `json:"errors,omitempty"`
}

// validateAnnotationUpdate validates a single annotation update
func validateAnnotationUpdate(update BulkAnnotationUpdate) error {
	if update.ItemID == "" {
		return errors.New("itemId is required")
	}

	if update.ItemType != "song" && update.ItemType != "album" && update.ItemType != "artist" {
		return errors.New("itemType must be 'song', 'album', or 'artist'")
	}

	if update.Rating != nil && (*update.Rating < 0 || *update.Rating > 5) {
		return errors.New("rating must be between 0 and 5")
	}

	if update.PlayCount != nil && *update.PlayCount < 0 {
		return errors.New("playCount cannot be negative")
	}

	return nil
}

// getRepositoryForItemType returns the appropriate repository based on item type
func getRepositoryForItemType(ds model.DataStore, ctx *http.Request, itemType string) (model.AnnotatedRepository, error) {
	switch itemType {
	case "song":
		return ds.MediaFile(ctx.Context()), nil
	case "album":
		return ds.Album(ctx.Context()), nil
	case "artist":
		return ds.Artist(ctx.Context()), nil
	default:
		return nil, errors.New("unsupported item type")
	}
}

// applyAnnotationUpdate applies a single annotation update using the existing safe methods
func applyAnnotationUpdate(repo model.AnnotatedRepository, update BulkAnnotationUpdate) error {
	// Apply rating update
	if update.Rating != nil {
		err := repo.SetRating(*update.Rating, update.ItemID)
		if err != nil {
			return err
		}
	}

	// Apply starred update
	if update.Starred != nil {
		err := repo.SetStar(*update.Starred, update.ItemID)
		if err != nil {
			return err
		}
	}

	// Apply play count update using incremental method
	if update.PlayCount != nil && *update.PlayCount > 0 {
		playDate := time.Now()
		if update.PlayDate != nil {
			playDate = *update.PlayDate
		}

		// Use IncPlayCount multiple times to safely increment
		for i := 0; i < *update.PlayCount; i++ {
			err := repo.IncPlayCount(update.ItemID, playDate)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// bulkUpdateAnnotations handles bulk annotation updates
func bulkUpdateAnnotations(ds model.DataStore, broker events.Broker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		user, _ := request.UserFrom(ctx)

		// Parse request body
		var req BulkAnnotationRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			log.Error(ctx, "Error decoding bulk annotation request", err)
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			return
		}

		if len(req.Updates) == 0 {
			http.Error(w, "No updates provided", http.StatusBadRequest)
			return
		}

		// Validate all updates first
		for i, update := range req.Updates {
			if err := validateAnnotationUpdate(update); err != nil {
				log.Error(ctx, "Validation error for update", "index", i, "error", err)
				http.Error(w, "Validation error: "+err.Error(), http.StatusBadRequest)
				return
			}
		}

		response := BulkAnnotationResponse{}
		event := &events.RefreshResource{}

		// Process updates in a transaction for safety
		err := ds.WithTx(func(tx model.DataStore) error {
			for _, update := range req.Updates {
				repo, err := getRepositoryForItemType(tx, r, update.ItemType)
				if err != nil {
					response.Failed++
					response.Errors = append(response.Errors, "Invalid item type for "+update.ItemID+": "+err.Error())
					continue
				}

				// Check if item exists
				var exists bool
				switch update.ItemType {
				case "song":
					exists, err = tx.MediaFile(ctx).Exists(update.ItemID)
				case "album":
					exists, err = tx.Album(ctx).Exists(update.ItemID)
				case "artist":
					exists, err = tx.Artist(ctx).Exists(update.ItemID)
				}

				if err != nil {
					response.Failed++
					response.Errors = append(response.Errors, "Error checking existence of "+update.ItemID+": "+err.Error())
					continue
				}

				if !exists {
					response.Failed++
					response.Errors = append(response.Errors, "Item not found: "+update.ItemID)
					continue
				}

				// Apply the annotation update
				err = applyAnnotationUpdate(repo, update)
				if err != nil {
					response.Failed++
					response.Errors = append(response.Errors, "Error updating "+update.ItemID+": "+err.Error())
					continue
				}

				response.Success++
				event.With(update.ItemType, update.ItemID)
				log.Debug(ctx, "Bulk annotation update applied", "user", user.UserName, "itemId", update.ItemID, "itemType", update.ItemType)
			}

			return nil
		})

		if err != nil {
			log.Error(ctx, "Error in bulk annotation transaction", err)
			http.Error(w, "Transaction error: "+err.Error(), http.StatusInternalServerError)
			return
		}

		// Send refresh events if any updates succeeded
		if response.Success > 0 {
			broker.SendMessage(ctx, event)
		}

		// Return response
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(response); err != nil {
			log.Error(ctx, "Error encoding bulk annotation response", err)
		}

		log.Info(ctx, "Bulk annotation update completed", "user", user.UserName, "success", response.Success, "failed", response.Failed)
	}
}