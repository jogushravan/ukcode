import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';
import { HttpClient, HttpClientModule } from '@angular/common/http';
import { FormsModule } from '@angular/forms';

interface AnalysisStatus {
  analysis_id?: string;
  entity_id?: string;
  entity_name?: string;
  status?: string;
  start_time?: string;
  steps?: {
    bronze_ingestion?: { status: string; message: string };
    silver_parsing?: { status: string; message: string };
    silver_chunking?: { status: string; message: string };
    silver_indexing?: { status: string; message: string };
    gold_inference?: { status: string; message: string };
  };
}

interface DebugLog {
  timestamp: Date;
  level: string;
  message: string;
}

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [CommonModule, HttpClientModule, FormsModule],
  templateUrl: './app.html',
  styleUrl: './app.scss'
})
export class App {
  title = 'Financial Analyzer UK';
  
  // UI State
  activeTab = 'upload';
  
  // File Upload
  uploadedPdfs: File[] = [];
  uploadedChecklist: File | null = null;
  
  // Analysis Configuration
  analysisConfig = {
    entity_id: 'UK_COMPANY',
    entity_name: 'UK Company Ltd'
  };
  
  // Status and Results
  analysisStatus: AnalysisStatus | null = null;
  analysisResults: any = null;
  apiConnected = false;
  lastStatusCheck = '';
  
  // Debug
  debugLogs: DebugLog[] = [];
  
  constructor(private http: HttpClient) {
    this.checkApiConnection();
    this.addDebugLog('info', 'Application initialized');
  }
  
  // File Upload Methods
  onDragOver(event: DragEvent) {
    event.preventDefault();
  }
  
  onDropPdf(event: DragEvent) {
    event.preventDefault();
    const files = event.dataTransfer?.files;
    if (files) {
      for (let i = 0; i < files.length; i++) {
        if (files[i].type === 'application/pdf') {
          this.uploadedPdfs.push(files[i]);
        }
      }
    }
  }
  
  onDropChecklist(event: DragEvent) {
    event.preventDefault();
    const files = event.dataTransfer?.files;
    if (files && files.length > 0) {
      const file = files[0];
      if (file.name.endsWith('.xlsx') || file.name.endsWith('.xls') || file.name.endsWith('.csv')) {
        this.uploadedChecklist = file;
      }
    }
  }
  
  onPdfSelect(event: any) {
    const files = event.target.files;
    for (let file of files) {
      this.uploadedPdfs.push(file);
    }
  }
  
  onChecklistSelect(event: any) {
    const file = event.target.files[0];
    if (file) {
      this.uploadedChecklist = file;
    }
  }
  
  formatFileSize(bytes: number): string {
    if (bytes === 0) return '0 Bytes';
    const k = 1024;
    const sizes = ['Bytes', 'KB', 'MB', 'GB'];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
  }
  
  async uploadFiles() {
    try {
      this.addDebugLog('info', 'Starting file upload...');
      
      // Upload PDFs
      const formData = new FormData();
      for (let pdf of this.uploadedPdfs) {
        formData.append('files', pdf);
      }
      
      await this.http.post('http://localhost:8000/api/upload/pdf', formData).toPromise();
      
      // Upload checklist
      if (this.uploadedChecklist) {
        const checklistFormData = new FormData();
        checklistFormData.append('file', this.uploadedChecklist);
        await this.http.post('http://localhost:8000/api/upload/checklist', checklistFormData).toPromise();
      }
      
      this.addDebugLog('success', 'Files uploaded successfully');
      this.activeTab = 'process';
      
    } catch (error) {
      this.addDebugLog('error', `Upload failed: ${error}`);
    }
  }
  
  // Processing Methods
  async runBronzeLayer() {
    try {
      this.addDebugLog('info', 'Starting bronze layer processing...');
      await this.http.post('http://localhost:8000/api/analysis/run-bronze', {}).toPromise();
      this.refreshStatus();
      this.addDebugLog('success', 'Bronze layer completed');
    } catch (error) {
      this.addDebugLog('error', `Bronze layer failed: ${error}`);
    }
  }
  
  async runSilverLayer() {
    try {
      this.addDebugLog('info', 'Starting silver layer processing...');
      await this.http.post('http://localhost:8000/api/analysis/run-silver', {}).toPromise();
      this.refreshStatus();
      this.addDebugLog('success', 'Silver layer completed');
    } catch (error) {
      this.addDebugLog('error', `Silver layer failed: ${error}`);
    }
  }
  
  async runGoldLayer() {
    try {
      this.addDebugLog('info', 'Starting gold layer processing...');
      await this.http.post('http://localhost:8000/api/analysis/run-gold', {}).toPromise();
      this.refreshStatus();
      this.addDebugLog('success', 'Gold layer completed');
      this.loadResults();
    } catch (error) {
      this.addDebugLog('error', `Gold layer failed: ${error}`);
    }
  }
  
  // Status and Results Methods
  async checkApiConnection() {
    try {
      await this.http.get('http://localhost:8000/').toPromise();
      this.apiConnected = true;
      this.addDebugLog('info', 'API connection established');
    } catch {
      this.apiConnected = false;
      this.addDebugLog('error', 'API connection failed');
    }
  }
  
  async refreshStatus() {
    try {
      const status = await this.http.get<AnalysisStatus>('http://localhost:8000/api/analysis/status').toPromise();
      this.analysisStatus = status || null;
      this.lastStatusCheck = new Date().toLocaleTimeString();
    } catch (error) {
      this.addDebugLog('error', `Status refresh failed: ${error}`);
    }
  }
  
  async loadResults() {
    try {
      const results = await this.http.get('http://localhost:8000/api/analysis/results').toPromise();
      this.analysisResults = results;
      this.activeTab = 'results';
    } catch (error) {
      this.addDebugLog('error', `Failed to load results: ${error}`);
    }
  }
  
  // UI Helper Methods
  canRunStep(layer: string): boolean {
    if (!this.analysisStatus) return layer === 'bronze';
    
    const steps = this.analysisStatus.steps;
    if (!steps) return layer === 'bronze';
    
    switch (layer) {
      case 'bronze':
        return true;
      case 'silver':
        return steps.bronze_ingestion?.status === 'completed';
      case 'gold':
        return steps.silver_indexing?.status === 'completed';
      default:
        return false;
    }
  }
  
  getStepStatusClass(stepName: string): string {
    const status = this.analysisStatus?.steps?.[stepName as keyof typeof this.analysisStatus.steps]?.status;
    return `status-${status || 'pending'}`;
  }
  
  getStepStatusText(stepName: string): string {
    const status = this.analysisStatus?.steps?.[stepName as keyof typeof this.analysisStatus.steps]?.status;
    return status || 'pending';
  }
  
  // Results Methods
  getAnsweredCount(): number {
    return this.analysisResults?.questions_answered?.filter((q: any) => q.answer !== 'N/A').length || 0;
  }
  
  getQuarantineCount(): number {
    return this.analysisResults?.processing_stats?.quarantined || 0;
  }
  
  truncateText(text: string, maxLength: number): string {
    return text.length > maxLength ? text.substring(0, maxLength) + '...' : text;
  }
  
  formatDateTime(dateTime: string): string {
    return new Date(dateTime).toLocaleString();
  }
  
  formatTime(timestamp: Date): string {
    return timestamp.toLocaleTimeString();
  }
  
  async downloadResults() {
    try {
      const response = await this.http.get('http://localhost:8000/api/download/results', { 
        responseType: 'blob' 
      }).toPromise();
      
      const url = window.URL.createObjectURL(response as Blob);
      const link = document.createElement('a');
      link.href = url;
      link.download = `financial_analysis_results_${new Date().toISOString().slice(0,10)}.json`;
      link.click();
      window.URL.revokeObjectURL(url);
      
    } catch (error) {
      this.addDebugLog('error', `Download failed: ${error}`);
    }
  }
  
  exportToCsv() {
    this.addDebugLog('info', 'CSV export not yet implemented');
  }
  
  // Debug Methods
  addDebugLog(level: string, message: string) {
    this.debugLogs.unshift({
      timestamp: new Date(),
      level: level,
      message: message
    });
    
    if (this.debugLogs.length > 100) {
      this.debugLogs = this.debugLogs.slice(0, 100);
    }
  }
  
  getFlowStepClass(layer: string): string {
    return 'flow-pending';
  }
  
  getFlowStepStatus(layer: string): string {
    return 'Pending';
  }
  
  clearLogs() {
    this.debugLogs = [];
    this.addDebugLog('info', 'Debug logs cleared');
  }
  
  exportDebugInfo() {
    const debugInfo = {
      timestamp: new Date().toISOString(),
      analysisStatus: this.analysisStatus,
      logs: this.debugLogs,
      systemInfo: {
        apiConnected: this.apiConnected,
        lastStatusCheck: this.lastStatusCheck
      }
    };
    
    const blob = new Blob([JSON.stringify(debugInfo, null, 2)], { type: 'application/json' });
    const url = window.URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = `debug_info_${new Date().toISOString().slice(0,19)}.json`;
    link.click();
    window.URL.revokeObjectURL(url);
  }
}
