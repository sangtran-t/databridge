package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/sangtran-t/databridge/internal/domain"
)

const IndexName = "transactions"

// IndexDocument upserts an ESDocument into Elasticsearch.
// The document _id is set to doc.ID (the transaction UUID) for idempotency.
// Using op_type "index" (not "create") ensures at-least-once delivery is safe.
func IndexDocument(ctx context.Context, client *elasticsearch.Client, doc domain.ESDocument) error {
	docBytes, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal es document: %w", err)
	}

	res, err := client.Index(
		IndexName,
		bytes.NewReader(docBytes),
		client.Index.WithDocumentID(doc.ID),
		client.Index.WithContext(ctx),
		client.Index.WithOpType("index"),
	)
	if err != nil {
		return fmt.Errorf("es index document: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, res.Body)
		res.Body.Close()
	}()

	if res.IsError() {
		body, _ := io.ReadAll(res.Body)
		return fmt.Errorf("es index error [%s]: %s", res.Status(), string(body))
	}
	return nil
}

// CountDocuments returns the total document count in the transactions index.
func CountDocuments(ctx context.Context, client *elasticsearch.Client) (int64, error) {
	res, err := client.Count(
		client.Count.WithIndex(IndexName),
		client.Count.WithContext(ctx),
	)
	if err != nil {
		return 0, fmt.Errorf("es count: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		body, _ := io.ReadAll(res.Body)
		return 0, fmt.Errorf("es count error [%s]: %s", res.Status(), string(body))
	}

	var result struct {
		Count int64 `json:"count"`
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		return 0, fmt.Errorf("decode es count response: %w", err)
	}
	return result.Count, nil
}

// MGetDocuments fetches multiple documents by ID using the Multi Get API.
// Returns the set of IDs that were found (exist in ES).
func MGetDocuments(ctx context.Context, client *elasticsearch.Client, ids []string) (map[string]bool, error) {
	body := map[string]any{
		"ids": ids,
	}
	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal mget body: %w", err)
	}

	res, err := client.Mget(
		bytes.NewReader(bodyBytes),
		client.Mget.WithIndex(IndexName),
		client.Mget.WithContext(ctx),
	)
	if err != nil {
		return nil, fmt.Errorf("es mget: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		bodyBytes, _ := io.ReadAll(res.Body)
		return nil, fmt.Errorf("es mget error [%s]: %s", res.Status(), string(bodyBytes))
	}

	var result struct {
		Docs []struct {
			ID    string `json:"_id"`
			Found bool   `json:"found"`
		} `json:"docs"`
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode mget response: %w", err)
	}

	found := make(map[string]bool, len(result.Docs))
	for _, doc := range result.Docs {
		if doc.Found {
			found[doc.ID] = true
		}
	}
	return found, nil
}

// EnsureIndex creates the transactions index with the correct mapping if it
// does not already exist. This is a no-op if the index already exists.
func EnsureIndex(ctx context.Context, client *elasticsearch.Client, mappingJSON []byte) error {
	// Check if index exists.
	existsRes, err := client.Indices.Exists(
		[]string{IndexName},
		client.Indices.Exists.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("check index exists: %w", err)
	}
	defer existsRes.Body.Close()

	if existsRes.StatusCode == 200 {
		// Index already exists.
		return nil
	}

	// Create the index with the explicit mapping.
	res, err := client.Indices.Create(
		IndexName,
		client.Indices.Create.WithBody(bytes.NewReader(mappingJSON)),
		client.Indices.Create.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("create es index: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		body, _ := io.ReadAll(res.Body)
		return fmt.Errorf("create es index error [%s]: %s", res.Status(), string(body))
	}
	return nil
}

// SearchResult represents the result of an Elasticsearch search query.
type SearchResult struct {
	Total    int64              `json:"total"`
	TookMs   int64              `json:"took_ms"`
	Results  []domain.ESDocument `json:"results"`
}

// Search executes a search query and returns matching documents.
func Search(ctx context.Context, client *elasticsearch.Client, query map[string]any) (*SearchResult, error) {
	queryBytes, err := json.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("marshal search query: %w", err)
	}

	res, err := client.Search(
		client.Search.WithIndex(IndexName),
		client.Search.WithBody(bytes.NewReader(queryBytes)),
		client.Search.WithContext(ctx),
	)
	if err != nil {
		return nil, fmt.Errorf("es search: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		body, _ := io.ReadAll(res.Body)
		return nil, fmt.Errorf("es search error [%s]: %s", res.Status(), string(body))
	}

	var rawResult struct {
		Took int64 `json:"took"`
		Hits struct {
			Total struct {
				Value int64 `json:"value"`
			} `json:"total"`
			Hits []struct {
				Source json.RawMessage `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(res.Body).Decode(&rawResult); err != nil {
		return nil, fmt.Errorf("decode search response: %w", err)
	}

	result := &SearchResult{
		Total:  rawResult.Hits.Total.Value,
		TookMs: rawResult.Took,
	}
	for _, hit := range rawResult.Hits.Hits {
		var doc domain.ESDocument
		if err := json.Unmarshal(hit.Source, &doc); err != nil {
			return nil, fmt.Errorf("unmarshal hit source: %w", err)
		}
		result.Results = append(result.Results, doc)
	}

	return result, nil
}

// GetDocument retrieves a single document from Elasticsearch by ID.
// Returns nil if the document does not exist.
func GetDocument(ctx context.Context, client *elasticsearch.Client, id string) (*domain.ESDocument, error) {
	res, err := client.Get(
		IndexName, id,
		client.Get.WithContext(ctx),
	)
	if err != nil {
		return nil, fmt.Errorf("es get document: %w", err)
	}
	defer res.Body.Close()

	if res.StatusCode == 404 {
		return nil, nil
	}
	if res.IsError() {
		body, _ := io.ReadAll(res.Body)
		return nil, fmt.Errorf("es get error [%s]: %s", res.Status(), string(body))
	}

	var result struct {
		Source domain.ESDocument `json:"_source"`
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode get response: %w", err)
	}
	return &result.Source, nil
}

// DeleteStaleIndex is a utility for setup scripts — deletes index if it exists.
func DeleteStaleIndex(ctx context.Context, client *elasticsearch.Client) error {
	res, err := client.Indices.Delete(
		[]string{IndexName},
		client.Indices.Delete.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("delete es index: %w", err)
	}
	defer res.Body.Close()
	// 404 means it didn't exist — that's fine.
	if res.IsError() && res.StatusCode != 404 {
		body, _ := io.ReadAll(res.Body)
		return fmt.Errorf("delete es index error [%s]: %s", res.Status(), string(body))
	}
	return nil
}

