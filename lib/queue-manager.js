const EventEmitter = require('events');

class QueueManager extends EventEmitter {

  constructor(taskGraph, options = {}) {
    super();
    
    this.taskGraph = taskGraph;
    this.concurrency = options.concurrency || 4;
    this.autoStart = options.autoStart || false;
    this.adaptiveConcurrency = options.adaptiveConcurrency || null;
    
    this.running = new Map();
    this.queue = [];
    this.isProcessing = false;
    this.isPaused = false;
    

    this.stats = {
      completed: 0,
      failed: 0,
      total: 0,
      startTime: null,
      endTime: null
    };
    

    this._initEvents();
    

    if (this.autoStart) {
      this.start();
    }
  }
  

  _initEvents() {

    if (this.adaptiveConcurrency) {
      this.adaptiveConcurrency.on('concurrency-update', (newConcurrency) => {
        this.setConcurrency(newConcurrency);
      });
    }
  }
  

  start() {
    if (this.isProcessing) {
      return this;
    }
    
    this.isProcessing = true;
    this.isPaused = false;
    this.stats.startTime = this.stats.startTime || Date.now();
    this.stats.total = this.taskGraph.getAllTasks().size;
    

    this._updateQueue();
    

    this._processQueue();
    
    return this;
  }
  

  pause() {
    this.isPaused = true;
    this.emit('paused');
    return this;
  }
  

  resume() {
    if (!this.isProcessing || !this.isPaused) {
      return this.start();
    }
    
    this.isPaused = false;
    this._processQueue();
    this.emit('resumed');
    
    return this;
  }
  

  async stop(waitForRunning = true) {
    this.isProcessing = false;
    this.queue = [];
    
    if (waitForRunning && this.running.size > 0) {

      await Promise.all(Array.from(this.running.values()));
    }
    
    this.stats.endTime = Date.now();
    this.emit('stopped');
    
    return this;
  }
  

  setConcurrency(concurrency) {
    if (typeof concurrency !== 'number' || concurrency < 1) {
      throw new Error('Concurrency must be a positive number');
    }
    
    this.concurrency = concurrency;
    this.emit('concurrency-changed', concurrency);
    

    if (this.isProcessing && !this.isPaused) {
      this._processQueue();
    }
    
    return this;
  }
  

  _updateQueue() {
    const readyTasks = this.taskGraph.getReadyTasks();
    

    for (const taskId of readyTasks) {
      if (!this.queue.includes(taskId) && !this.running.has(taskId)) {
        this.queue.push(taskId);
      }
    }

    // Higher priority first. Tasks without one default to 0, so existing
    // callers keep insertion order.
    this.queue.sort((a, b) => {
      const pa = this.taskGraph.getTask(a)?.priority || 0;
      const pb = this.taskGraph.getTask(b)?.priority || 0;
      return pb - pa;
    });
  }
  

  async _processQueue() {
    if (!this.isProcessing || this.isPaused) {
      return;
    }
    

    while (this.queue.length > 0 && this.running.size < this.concurrency) {
      const taskId = this.queue.shift();
      await this._executeTask(taskId);
    }
  }
  

  // A task that hangs forever holds a concurrency slot forever, which stalls the
  // whole queue rather than just that task. timeout is per attempt.
  _runOnce(task) {
    if (!task.timeout) return task.execute(task);

    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`Task timed out after ${task.timeout}ms`));
      }, task.timeout);

      Promise.resolve(task.execute(task))
        .then(resolve, reject)
        .finally(() => clearTimeout(timer));
    });
  }

  // Retries are the reason most queue tasks fail once and never recover. Delay
  // doubles each attempt so a struggling service is not hammered.
  async _runWithRetry(taskId, task) {
    const attempts = Math.max(1, task.retries ? task.retries + 1 : 1);
    const baseDelay = task.retryDelay || 100;

    let lastError;
    for (let attempt = 1; attempt <= attempts; attempt++) {
      try {
        return await this._runOnce(task);
      } catch (error) {
        lastError = error;
        if (attempt === attempts) break;
        this.emit('task-retry', { taskId, task, attempt, error });
        const delay = baseDelay * Math.pow(2, attempt - 1);
        await new Promise((r) => setTimeout(r, delay));
      }
    }
    throw lastError;
  }

  async _executeTask(taskId) {
    const task = this.taskGraph.getTask(taskId);
    

    const taskPromise = (async () => {
      try {
        this.emit('task-start', { taskId, task });

        const result = await this._runWithRetry(taskId, task);
        

        this.taskGraph.markCompleted(taskId);
        this.stats.completed++;
        
        this.emit('task-complete', { taskId, task, result });
        

        if (this.taskGraph.isComplete()) {
          this.stats.endTime = Date.now();
          this.emit('queue-complete', this.stats);
        }
      } catch (error) {
        // Mark it settled so getReadyTasks stops handing it back. Retries have
        // already been exhausted by the time we get here.
        this.taskGraph.markFailed(taskId);
        this.stats.failed++;
        this.emit('task-error', { taskId, task, error });

        if (this.taskGraph.isComplete()) {
          this.stats.endTime = Date.now();
          this.emit('queue-complete', this.stats);
        }
      } finally {

        this.running.delete(taskId);
        

        this._updateQueue();
        this._processQueue();
      }
    })();
    

    this.running.set(taskId, taskPromise);
  }
  

  getStats() {
    return {
      ...this.stats,
      running: this.running.size,
      queued: this.queue.length,
      concurrency: this.concurrency,
      isProcessing: this.isProcessing,
      isPaused: this.isPaused,
      duration: this.stats.endTime 
        ? (this.stats.endTime - this.stats.startTime) 
        : (this.stats.startTime ? (Date.now() - this.stats.startTime) : 0)
    };
  }
  

  reset() {
    this.stop(false);
    this.taskGraph.reset();
    this.running.clear();
    this.queue = [];
    
    this.stats = {
      completed: 0,
      failed: 0,
      total: 0,
      startTime: null,
      endTime: null
    };
    
    this.emit('reset');
    
    return this;
  }
}

module.exports = QueueManager;