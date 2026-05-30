import time
import sys
from sklearn.datasets import make_classification
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split

def main():
    print("=== Machine Learning Training Demo Job ===", flush=True)
    print("Generating artificial dataset (50,000 samples, 20 features)...", flush=True)
    
    t0 = time.time()
    X, y = make_classification(n_samples=50000, n_features=20, random_state=42)
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
    print(f"Dataset ready. Train size: {X_train.shape[0]}, Test size: {X_test.shape[0]}", flush=True)
    
    print("Training Random Forest Classifier (100 estimators, using all CPU cores)...", flush=True)
    clf = RandomForestClassifier(n_estimators=100, random_state=42, n_jobs=-1)
    clf.fit(X_train, y_train)
    
    print("Evaluating model accuracy on test dataset...", flush=True)
    accuracy = clf.score(X_test, y_test)
    
    t1 = time.time()
    print(f"Model training complete! Accuracy achieved: {accuracy * 100:.2f}%", flush=True)
    print(f"Total ML job execution time: {t1 - t0:.2f} seconds", flush=True)

if __name__ == "__main__":
    main()
