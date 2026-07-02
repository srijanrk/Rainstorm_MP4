# RainStorm Web UI Enhancement

## Overview

The RainStorm web UI has been enhanced to provide full feature parity with the CLI interface. Users can now perform all job submission, task management, and task killing operations through an intuitive web interface.

## New Features

### 1. Job Submission Interface (`/submit-job` tab)

**Equivalent to:** `rainstorm submit` CLI command

**Features:**
- **Basic Configuration:**
  - Number of stages (1+)
  - Tasks per stage (1+)
  
- **Stage Configuration:**
  - Dynamic stage addition/removal
  - Executable path for each stage
  - Arguments for each stage (comma-separated)
  - Visual stage management with add/remove buttons

- **Streaming Configuration:**
  - HYDFS source path
  - HYDFS destination path
  - Exactly-once processing toggle
  - Autoscaling enable/disable
  - Input rate (tuples/sec)
  - Low/high watermark values

**Form Validation:**
- Required field validation
- Numeric input validation
- Stage configuration validation
- Real-time error/success feedback

### 2. Task Management Interface (`/task-management` tab)

**Equivalent to:** `rainstorm list_tasks` CLI command

**Features:**
- **Task Listing:**
  - Task ID
  - Worker ID
  - Process ID (PID)
  - Executable path
  - Log file location
  - Task status with color-coded badges
  
- **Task Actions:**
  - Kill running tasks (with confirmation)
  - Real-time task status updates
  - Refresh button for manual updates

### 3. Task Killing Functionality

**Equivalent to:** `rainstorm kill_task` CLI command

**Features:**
- **Kill Button:** Available for running tasks only
- **Confirmation Dialog:** Prevents accidental task termination
- **Success/Error Feedback:** Toast notifications for operation results
- **Auto-refresh:** Task list refreshes after successful kill operations

### 4. Navigation and UI Improvements

**New Navigation:**
- Three main tabs: Dashboard, Submit Job, Task Management
- Active tab highlighting
- Smooth tab switching with content management

**Enhanced Styling:**
- Consistent dark theme with accent colors
- Responsive design for mobile devices
- Professional card-based layout
- Status badges with color coding
- Loading spinners and progress indicators

## API Endpoints

### New HTTP Endpoints

1. **POST `/api/jobs/submit`**
   - Submit new streaming jobs
   - Request body: JobConfig JSON
   - Response: Success status and job ID

2. **GET `/api/tasks`**
   - List all running tasks with details
   - Response: Task list with full metadata

3. **POST `/api/tasks/kill`**
   - Kill specific tasks by worker and PID
   - Request body: Worker ID and PID
   - Response: Success status and operation message

### Existing Endpoints (Enhanced)

1. **GET `/api/status`**
   - Enhanced to include worker and task status
   - Real-time updates every 2.5 seconds

## Usage Guide

### Submitting a Job via Web UI

1. **Navigate to Submit Job tab**
2. **Configure Basic Settings:**
   - Set number of stages (e.g., 2)
   - Set tasks per stage (e.g., 3)

3. **Configure Stages:**
   - Stage 1: Executable (e.g., `operators/pattern_filter`), Arguments (e.g., `pattern=error,case_sensitive=false`)
   - Stage 2: Executable (e.g., `operators/text_replacer`), Arguments (e.g., `pattern=error,replacement=warning`)
   - Add/remove stages as needed

4. **Configure Streaming:**
   - Source path: HYDFS input directory
   - Destination path: Output file path
   - Configure exactly-once and autoscaling options
   - Set input rate and watermark values

5. **Submit Job:**
   - Click "Submit Job" button
   - Monitor status in the notification area
   - Check Dashboard for real-time updates

### Available Operators

The system provides several built-in operators for common streaming operations:

- **Filtering**: `operators/pattern_filter` - Filter data based on patterns
  - Arguments: `pattern=<text>`, `case_sensitive=<true|false>`
  
- **Transformation**: `operators/text_replacer` - Replace text using regex patterns
  - Arguments: `pattern=<regex>`, `replacement=<text>`
  
- **Transformation**: `operators/field_extractor` - Extract specific fields from delimited data
  - Arguments: `field_indices=<comma_separated_indices>`, `delimiter=<delimiter>`
  
- **Aggregation**: `operators/count_aggregator` - Count occurrences of data
  - Arguments: `group_by_field=<field_index>`

### Example Job Configurations

**Filter and Count Example:**
- Stage 1: `operators/pattern_filter` with arguments `pattern=error,case_sensitive=false`
- Stage 2: `operators/count_aggregator` with arguments `group_by_field=0`

**Filter and Transform Example:**
- Stage 1: `operators/pattern_filter` with arguments `pattern=warning,case_sensitive=false`
- Stage 2: `operators/field_extractor` with arguments `field_indices=0,1,2`

**Multiple Transformations:**
- Stage 1: `operators/pattern_filter` with arguments `pattern=data,case_sensitive=false`
- Stage 2: `operators/text_replacer` with arguments `pattern=old,replacement=new`
- Stage 3: `operators/count_aggregator` with arguments `group_by_field=1`

### Managing Tasks via Web UI

1. **Navigate to Task Management tab**
2. **View Task List:**
   - See all running tasks with full details
   - Monitor task status with color-coded badges
   - Check worker assignments and PIDs

3. **Kill Tasks (if needed):**
   - Click red "✕" button next to running tasks
   - Confirm the kill operation
   - View operation results in toast notifications

### Dashboard Monitoring

1. **Real-time Metrics:**
   - Worker count and status
   - Active task count
   - Free slot availability
   - Pending task count

2. **Topology View:**
   - Stage-by-stage task distribution
   - Worker assignments
   - Task status overview

## Comparison with CLI

| CLI Command | Web UI Equivalent | Status |
|-------------|-------------------|---------|
| `rainstorm submit` | Submit Job tab | ✅ Complete |
| `rainstorm list_tasks` | Task Management tab | ✅ Complete |
| `rainstorm kill_task` | Kill button in Task Management | ✅ Complete |
| Dashboard monitoring | Dashboard tab | ✅ Enhanced |

## Testing

### Quick Test

1. **Start the leader:**
   ```bash
   ./bin/leader
   ```

2. **Open web browser:**
   ```
   http://localhost:9090
   ```

3. **Test functionality:**
   - Navigate between tabs
   - Submit a test job
   - View task management
   - Test task killing (if tasks exist)

### API Testing

Run the provided test script:
```bash
./test_webui.sh
```

This tests all new API endpoints for proper functionality.

## Technical Implementation

### Frontend Technologies
- **HTML5** for structure
- **CSS3** with custom properties for styling
- **Vanilla JavaScript** for interactivity
- **Responsive design** for mobile compatibility

### Backend Implementation
- **Go HTTP handlers** in `internal/leader/dashboard.go`
- **JSON API endpoints** following REST conventions
- **Error handling** with proper HTTP status codes
- **Input validation** for all endpoints

### Security Considerations
- Input validation on all form fields
- CSRF protection through same-origin requests
- Proper error handling without information leakage

## Future Enhancements

Potential improvements for future versions:
1. Job history and logs viewing
2. Worker management interface
3. Real-time task monitoring charts
4. Batch job operations
5. Configuration templates
6. Advanced filtering and search

## Troubleshooting

### Common Issues

1. **404 errors on new endpoints:**
   - Ensure you're using the updated leader binary
   - Check that the leader is running on the correct port

2. **Form validation errors:**
   - Check required fields are filled
   - Verify numeric inputs are valid numbers
   - Ensure stage configurations are complete

3. **Task management not showing data:**
   - Check if any tasks are currently running
   - Verify worker connections are active
   - Refresh the task list

### Debug Mode

Enable debug logging in the leader to troubleshoot issues:
```bash
export DEBUG=1
./bin/leader
```

## Conclusion

The enhanced RainStorm web UI now provides complete feature parity with the CLI interface while maintaining an intuitive, user-friendly design. Users can perform all streaming job operations through the web interface, making RainStorm more accessible and easier to use in production environments.
