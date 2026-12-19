package main

// We will write the structure of the SST file as follows:

// 1. Magic number (8 bytes)
// 2. Number of records (8 bytes)
// 3. Key length (8 bytes)
// 4. Key (variable length)
// 5. Value length (8 bytes)
// 6. Value (variable length)

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
)

type SSTManager interface {
	WriteToSST(filename string, records map[string]string) error
}

// The mySSTManager struct implements the SSTManager interface.
// It will manage multiple SST files. It will keep track of the number of SST files and their names in a separate file.
// It will also keep track of the SST files in memory.

type SSTMap struct {
	mp map[string]Tuple
}

func newSSTMap() *SSTMap {
	v := make(map[string]Tuple)
	return &SSTMap{mp: v}
}

func (stm *SSTMap) LoadToMem(fl *os.File) error {

	// Read magic number
	var magic uint64
	if err := binary.Read(fl, binary.LittleEndian, &magic); err != nil {
		return err
	}

	if magic != magicNumber {
		panic("Invalid SST file")
	}

	// Read system version
	var sysVersion uint64
	if err := binary.Read(fl, binary.LittleEndian, &sysVersion); err != nil {
		return err
	}

	if sysVersion != sysVers {
		panic("Non Compatible SST file (Check the system version)")
	}

	// Read number of records
	var numRecords uint64
	if err := binary.Read(fl, binary.LittleEndian, &numRecords); err != nil {
		return err
	}

	// Read records
	for i := uint64(0); i < numRecords; i++ {

		var length int64
		if err := binary.Read(fl, binary.BigEndian, &length); err != nil {
			return err
		}

		// Read the record data
		data := make([]byte, length)
		_, err := io.ReadFull(fl, data)
		if err != nil {
			return err
		}

		// Unmarshal the JSON data into a WALRecord
		var record FileRecord
		err = json.Unmarshal(data, &record)
		if err != nil {
			return err
		}

		// Put the record in the treemap
		stm.mp[record.Key] = Tuple{operation: string(record.Operation), value: record.Value}
	}
	return nil
}

type mySSTManager struct {
	// Number of SST files.
	sstCount uint64
	// #of SST files to be loaded to memory.
	loadCount uint64
	// Index of the first loaded SST file.
	loadIdx       uint64
	memSST        []SSTMap
	loadThreshold uint64
}

// From the directory, we will load all the SST files into memory.
// We will also load the info file into memory.
// The info file will contain the number of SST files and their names.
// The info file will be used to keep track of the number of SST files and their names.

// This function will create the SST manager.
// It will create the info file if it doesn't exist.
// It will also create the directory where the SST files will be stored.

func CheckAndClean() (uint64, error) {

	var numSSTFiles uint64
	// Create the directory if it doesn't exist
	if _, err := os.Stat(directory); os.IsNotExist(err) {
		numSSTFiles = 0
		if err := os.Mkdir(directory, 0755); err != nil {
			return 0, err
		}
	} else {
		files, err := os.ReadDir(directory)
		if err != nil {
			return 0, err
		}

		numSSTFiles = uint64(len(files))

		for _, file := range files {
			//fmt.Println(filepath.Ext(file.Name()))
			if filepath.Ext(file.Name()) == ext {
				//fmt.Println("probleeeme")
				if err := os.Remove(directory + "/" + file.Name()); err != nil {
					return 0, err
				}
				print("removed")
				numSSTFiles--
			}
		}
	}
	//print(uint64(numSSTFiles))
	return uint64(numSSTFiles), nil
}

func NewSSTManager(load uint64, treshold uint64) (*mySSTManager, error) {

	numSSTFiles, err := CheckAndClean()
	if err != nil {
		return nil, err
	}

	// 100 SSTMap.
	idx := math.Max(0, float64(numSSTFiles)-float64(defLoad))
	//fmt.Printf("idx: %d\n", int(idx))
	ss := make([]SSTMap, defLoad)

	// DEfault for loadCount = 100
	return &mySSTManager{
		sstCount:      numSSTFiles,
		loadCount:     uint64(load),
		loadIdx:       uint64(idx),
		memSST:        ss,
		loadThreshold: treshold}, nil
}

// This function will load the SST files into memory. From idxLoad to sstCount.
func (m *mySSTManager) LoadALL() error {

	// New wait group
	var wg sync.WaitGroup
	for i := m.loadIdx; i < m.sstCount; i++ {
		//fmt.Println(i - m.loadIdx)

		// Increment the wait group counter
		wg.Add(1)
		// To be removed.
		go func(i uint64, wg *sync.WaitGroup) error {
			defer wg.Done()
			fileName := fmt.Sprintf("%s/SST%d.sst", directory, i)
			file, err := os.OpenFile(fileName, os.O_RDWR|os.O_CREATE, 0644)
			if err != nil {
				return err
			}
			defer file.Close()

			// Load the SST file into memory.
			m.memSST[i-m.loadIdx].mp = make(map[string]Tuple)
			if err := m.memSST[i-m.loadIdx].LoadToMem(file); err != nil {
				return err
			}

			// Decrement the wait group counter
			return nil
		}(i, &wg)
	}

	// Wait for all the goroutines to finish
	wg.Wait()

	fmt.Println("All SST files loaded into memory")
	fmt.Printf("There are %d SST files in memory\n", len(m.memSST))
	// Print the size of each SST file in memory.
	/* for i := 0; i < len(m.memSST); i++ {
		fmt.Printf("SST%d size: %d\n", i, len(m.memSST[i].mp))
	} */
	return nil
}

func (m *mySSTManager) SearchInSST(key string, idx uint64) (string, error) {

	filename := fmt.Sprintf("%s/SST%d.sst", directory, idx)
	file, err := os.OpenFile(filename, os.O_RDWR|os.O_CREATE, 0644)
	defer file.Close()

	if err != nil {
		return "", err
	}

	// Read magic number
	var magic uint64
	if err := binary.Read(file, binary.LittleEndian, &magic); err != nil {
		return "", err
	}

	if magic != magicNumber {
		panic("Invalid SST file")
	}

	// Read system version
	var sysVersion uint64
	if err := binary.Read(file, binary.LittleEndian, &sysVersion); err != nil {
		return "", err
	}

	if sysVersion != sysVers {
		panic("Non Compatible SST file (Check the system version)")
	}

	// Read number of records
	var numRecords uint64
	if err := binary.Read(file, binary.LittleEndian, &numRecords); err != nil {
		return "", err
	}

	// Read records
	for i := uint64(0); i < numRecords; i++ {

		var length int64
		if err := binary.Read(file, binary.BigEndian, &length); err != nil {
			return "", err
		}

		// Read the record data
		data := make([]byte, length)
		_, err := io.ReadFull(file, data)
		if err != nil {
			return "", err
		}

		// Unmarshal the JSON data into a WALRecord
		var record FileRecord
		err = json.Unmarshal(data, &record)
		if err != nil {
			return "", err
		}

		// check if the keys match
		if record.Key == key {
			if record.Operation == "del" {
				return "", errors.New("Key Deleted")
			}
			return record.Value, nil
		}
		// We can stop searching if the key is greater than the current key.
		if record.Key > key {
			return "", errors.New("Key Not Found")
		}

	}
	return "", errors.New("Key Not Found")
}

func (m *mySSTManager) SearchInDisk(key string) (string, error) {

	if m.loadIdx == 0 {
		return "", errors.New("Key Not Found")
	}
	for i := m.loadIdx - 1; ; i-- {

		if i > uint64(10000000) {
			panic("Strange Error Occured")
		}

		fmt.Println(i, m.loadIdx)
		val, err := m.SearchInSST(key, i)
		if err == nil {
			return val, nil
		}
		// if the key is deleted, we can stop searching.
		if err.Error() == "Key Deleted" {
			return "", errors.New("Key Deleted")
		}
		if i == 0 {
			return "", errors.New("Key Not Found")
		}
	}
	//return "", errors.New("Key Not Found")
}

func (m *mySSTManager) Search(key string) (string, error) {

	//fmt.Print("eee")
	// Search in the SST files in memory.
	for i := len(m.memSST) - 1; i >= 0; i-- {
		if val, b := m.memSST[i].mp[key]; b {
			if val.operation == "del" {
				return "", errors.New("Key Deleted")
			}
			return val.value, nil
		}
	}

	//fmt.Print("eee")

	// Search in the SST files on disk.
	res, err := m.SearchInDisk(key)
	//fmt.Print("eee")
	if err != nil {
		return "", err
	}
	return res, nil
}

// readSST returns every record of an SST file in key order.
func readSST(path string) ([]FileRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var magic, version, count uint64
	for _, v := range []*uint64{&magic, &version, &count} {
		if err := binary.Read(file, binary.LittleEndian, v); err != nil {
			return nil, err
		}
	}
	if magic != magicNumber || version != sysVers {
		return nil, fmt.Errorf("%s: not a compatible SST file", path)
	}

	var records []FileRecord
	for i := uint64(0); i < count; i++ {
		var length int64
		if err := binary.Read(file, binary.BigEndian, &length); err != nil {
			return nil, err
		}
		data := make([]byte, length)
		if _, err := io.ReadFull(file, data); err != nil {
			return nil, err
		}
		var r FileRecord
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, err
		}
		records = append(records, r)
	}
	return records, nil
}

// mergeRecords merges two sorted runs. When both contain a key, only the
// record of the newer run survives.
func mergeRecords(older, newer []FileRecord) []FileRecord {
	out := make([]FileRecord, 0, len(older)+len(newer))
	i, j := 0, 0
	for i < len(older) && j < len(newer) {
		switch {
		case older[i].Key < newer[j].Key:
			out = append(out, older[i])
			i++
		case older[i].Key > newer[j].Key:
			out = append(out, newer[j])
			j++
		default:
			out = append(out, newer[j])
			i++
			j++
		}
	}
	out = append(out, older[i:]...)
	return append(out, newer[j:]...)
}

// MergeSST merges SST i (older) and SST j (newer) into SST i/2.
func (m *mySSTManager) MergeSST(i, j uint64) error {
	name := func(n uint64, e string) string { return fmt.Sprintf("%s/SST%d%s", directory, n, e) }
	older, err := readSST(name(i, ".sst"))
	if err != nil {
		return err
	}
	newer, err := readSST(name(j, ".sst"))
	if err != nil {
		return err
	}
	merged := mergeRecords(older, newer)

	out, err := os.Create(name(i/2, ext))
	if err != nil {
		return err
	}
	defer out.Close()
	for _, v := range []uint64{magicNumber, sysVers, uint64(len(merged))} {
		if err := binary.Write(out, binary.LittleEndian, v); err != nil {
			return err
		}
	}
	for _, r := range merged {
		data, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if err := binary.Write(out, binary.BigEndian, int64(len(data))); err != nil {
			return err
		}
		if _, err := out.Write(data); err != nil {
			return err
		}
	}
	if err := out.Sync(); err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}

	if err := os.Remove(name(j, ".sst")); err != nil {
		return err
	}
	if err := os.Remove(name(i, ".sst")); err != nil {
		return err
	}
	return os.Rename(name(i/2, ext), name(i/2, ".sst"))
}

// WriteToSST writes the records to the SST file.
// All the records are stored in a treemap.
// To retrieve them in sorted order we will use the Iterator() method of the treemap.
